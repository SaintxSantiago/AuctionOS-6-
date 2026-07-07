"""
AuctionOS v4.0 - Master Institutional Auction Market State Machine Engine
Architecture: VPE (LTF Reconstruction) -> AcceptanceEngine -> AuctionObserver -> AuctionNarrator -> Playbooks -> Execution
"""

from __future__ import annotations
import logging
import json
import uuid
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field, asdict
from enum import Enum
from typing import List, Dict, Optional, Tuple, Set, Any

# ==============================================================================
# 0. OPERATIONAL CONFIGURATION & SYSTEM ENUMS
# ==============================================================================
logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(name)s: %(message)s')
logger = logging.getLogger("AuctionOS_V4_Production")

class MarketAuctionState(Enum):
    OBSERVE = "OBSERVE"
    OPENING_AUCTION_ROTATION = "OPENING_AUCTION_ROTATION"
    DOUBLE_DISTRIBUTION = "DOUBLE_DISTRIBUTION"
    BALANCED_AUCTION = "BALANCED_AUCTION"
    PRICE_DISCOVERY = "PRICE_DISCOVERY"

class DistributionType(Enum):
    UPPER = "UPPER"
    LOWER = "LOWER"
    SINGLE = "SINGLE"

class AcceptanceState(Enum):
    ACCEPTED = "ACCEPTED"
    REJECTED = "REJECTED"
    UNDECIDED = "UNDECIDED"

class RotationDirection(Enum):
    ROTATING_UP = "ROTATING_UP"
    ROTATING_DOWN = "ROTATING_DOWN"
    MEAN_REVERTING = "MEAN_REVERTING"
    BALANCED = "BALANCED"

class OrderStatus(Enum):
    UNSENT = "UNSENT"
    SUBMITTED = "SUBMITTED"
    FILLED = "FILLED"
    CANCELLED = "CANCELLED"
    REJECTED = "REJECTED"

class LivePositionState(Enum):
    UNINITIALIZED = "UNINITIALIZED"
    PENDING_ENTRY = "PENDING_ENTRY"
    OPEN = "OPEN"
    CLOSED = "CLOSED"

@dataclass(frozen=True)
class StructuralConfig:
    opening_proximity_pct: float = 0.0025
    value_area_pct: float = 0.70
    hvn_pct: float = 0.50
    lvn_pct: float = 0.20
    distribution_merge_ticks: int = 15
    balanced_range_max_pct: float = 0.008
    atr_period: int = 14
    
    # Acceptance Engine Threshold Parameters (Time + Volume business metrics)
    acceptance_min_ticks: int = 4
    acceptance_min_periods: int = 2
    acceptance_volume_baseline_multiplier: float = 1.2

@dataclass(frozen=True)
class ExecutionConfig:
    min_risk_pct: float = 0.0025       # Targets 0.25% - 0.60% Max Capital Risk clamping
    max_risk_pct: float = 0.0060       
    exhaustion_threshold_pct: float = 0.65  


# ==============================================================================
# 1. NEW STRUCTURAL OBJECT SCHEMAS
# ==============================================================================
@dataclass(frozen=True)
class Candle:
    timestamp: str
    session_id: str
    open: float
    high: float
    low: float
    close: float
    volume: float
    sub_footprint_deltas: List[Tuple[float, float]] = field(default_factory=list) # Price, Vol lower timeframe footprint rows

@dataclass(frozen=True)
class VolumeNode:
    price: float
    volume: float

@dataclass(frozen=True)
class DistributionCluster:
    cluster_id: str
    dist_type: DistributionType
    price_low: float
    price_high: float
    peak_price: float # This acts as the structural POC for this specific distribution
    total_volume: float

@dataclass(frozen=True)
class FairValueGap:
    upper_dist_id: str
    lower_dist_id: str
    price_low: float
    price_high: float
    lvn_center: float
    lvn_width: float
    acceptance_state: AcceptanceState
    rotation_direction: RotationDirection

@dataclass(frozen=True)
class SessionAuctionObjects:
    vah: float
    val: float
    poc: float
    high: float
    low: float
    distributions: Dict[str, DistributionCluster]
    fair_value_gap: Optional[FairValueGap]

@dataclass
class ExchangeOrder:
    order_id: str
    symbol: str
    order_type: str        
    direction: str         
    price: float
    quantity: float
    status: OrderStatus = OrderStatus.UNSENT
    exchange_ref_id: Optional[str] = None

@dataclass
class LivePositionRecord:
    position_id: str
    playbook_id: str
    symbol: str
    direction: str
    state: LivePositionState
    target_entry: float
    structural_stop: float
    structural_target: float # Completely structural now (E.g. Upper/Lower Distribution peak POC)
    allocated_quantity: float
    entry_order: ExchangeOrder
    exit_bracket_order: Optional[ExchangeOrder] = None
    close_reason: Optional[str] = None
    updated_at: float = field(default_factory=time.time)


# ==============================================================================
# 2. ADVANCED VOLATILITY & LOWER TIMEFRAME VALUE PROFILE ENGINE (NO SAMPLING)
# ==============================================================================
class VolatilityEngine:
    def __init__(self, period: int = 14):
        self.period = period
        self.history: List[float] = []
        self.prev_close: Optional[float] = None

    def update(self, bar: Candle) -> float:
        if self.prev_close is None:
            tr = bar.high - bar.low
        else:
            tr = max(bar.high - bar.low, abs(bar.high - self.prev_close), abs(bar.low - self.prev_close))
        self.history.append(tr)
        if len(self.history) > self.period * 3: self.history.pop(0)
        self.prev_close = bar.close
        return sum(self.history[-self.period:]) / self.period if len(self.history) >= self.period else max(tr, 1.0)


class VolumeProfileEngine:
    def __init__(self, tick_size: float, config: StructuralConfig):
        self.tick_size = tick_size
        self.config = config
        self.volume_by_price: Dict[float, float] = {}
        self.total_volume = 0.0
        self.session_high = float("-inf")
        self.session_low = float("inf")

    def snap(self, price: float) -> float:
        return round(round(price / self.tick_size) * self.tick_size, 5)

    def reset(self):
        self.volume_by_price.clear()
        self.total_volume = 0.0
        self.session_high = float("-inf")
        self.session_low = float("inf")

    def integrate_bar(self, bar: Candle):
        self.session_high = max(self.session_high, bar.high)
        self.session_low = min(self.session_low, bar.low)
        
        # Problem 6 Fix: Use true lower-timeframe reconstruction if available, avoid generic equal interpolation sampling loops
        if bar.sub_footprint_deltas:
            for exact_price, volume_weight in bar.sub_footprint_deltas:
                snapped_p = self.snap(exact_price)
                self.volume_by_price[snapped_p] = self.volume_by_price.get(snapped_p, 0.0) + volume_weight
                self.total_volume += volume_weight
        else:
            # Fallback to granular 1-tick mini stepped execution distribution blocks if footprints aren't provided
            price_span = max(bar.high - bar.low, self.tick_size)
            ticks_count = max(int(price_span / self.tick_size), 1)
            vol_per_tick = bar.volume / ticks_count
            for i in range(ticks_count):
                snapped_p = self.snap(bar.low + (i * self.tick_size))
                self.volume_by_price[snapped_p] = self.volume_by_price.get(snapped_p, 0.0) + vol_per_tick
                self.total_volume += vol_per_tick

    def compute_value_structures(self) -> Tuple[float, float, float]:
        if not self.volume_by_price: return 0.0, 0.0, 0.0
        poc = max(self.volume_by_price, key=self.volume_by_price.get)
        sorted_prices = sorted(self.volume_by_price.keys())
        poc_idx = sorted_prices.index(poc)
        lo_idx, hi_idx = poc_idx, poc_idx
        accumulated_vol = self.volume_by_price[poc]
        target_vol = self.total_volume * self.config.value_area_pct

        while accumulated_vol < target_vol and (lo_idx > 0 or hi_idx < len(sorted_prices) - 1):
            up_vol = self.volume_by_price[sorted_prices[hi_idx + 1]] if hi_idx < len(sorted_prices) - 1 else -1.0
            dn_vol = self.volume_by_price[sorted_prices[lo_idx - 1]] if lo_idx > 0 else -1.0
            if up_vol >= dn_vol and up_vol >= 0:
                hi_idx += 1
                accumulated_vol += up_vol
            elif dn_vol >= 0:
                lo_idx -= 1
                accumulated_vol += dn_vol
            else:
                break
        return poc, sorted_prices[hi_idx], sorted_prices[lo_idx]


# ==============================================================================
# 3. FIRST-CLASS COMPONENT: THE AUCTION ACCEPTANCE ENGINE (THE VISION CORE)
# ==============================================================================
class AcceptanceEngine:
    """
    Core Vision Engine: Tracks business conducted within low-volume nodes over time.
    Calculates if a price level has developed true acceptance, rejection, or remains undecided.
    """
    def __init__(self, config: StructuralConfig):
        self.config = config
        self.time_spent_ticks_in_lvn = 0
        self.volume_spent_in_lvn = 0.0
        self.periods_completed_in_lvn = 0
        self.current_lvn_zone: Optional[Tuple[float, float]] = None

    def evaluate_lvn_occupancy(self, current_bar: Candle, lvn_low: float, lvn_high: float, volume_baseline: float) -> AcceptanceState:
        # Check if the asset's current execution frame is inside the structural FVG gap boundaries
        is_inside_lvn = (lvn_low <= current_bar.close <= lvn_high) or (lvn_low <= current_bar.open <= lvn_high)
        
        if not is_inside_lvn:
            # Price drifted outside the vacuum; slowly decay metrics or evaluate sudden rejection vectors
            if self.time_spent_ticks_in_lvn > 0 and self.time_spent_ticks_in_lvn < self.config.acceptance_min_ticks:
                return AcceptanceState.REJECTED
            return AcceptanceState.UNDECIDED

        # Track Time + Volume footprint metrics within this specific bracket node
        self.time_spent_ticks_in_lvn += 1
        
        # Isolate volume spent explicitly inside the low volume boundaries
        if current_bar.sub_footprint_deltas:
            for exact_p, exact_v in current_bar.sub_footprint_deltas:
                if lvn_low <= exact_p <= lvn_high:
                    self.volume_spent_in_lvn += exact_v
        else:
            self.volume_spent_in_lvn += current_bar.volume
            
        self.periods_completed_in_lvn += 1

        # Evaluate pure structural Business Acceptance Rulesets
        has_sufficient_time = self.time_spent_ticks_in_lvn >= self.config.acceptance_min_ticks
        has_sufficient_periods = self.periods_completed_in_lvn >= self.config.acceptance_min_periods
        has_thick_volume = self.volume_spent_in_lvn >= (volume_baseline * self.config.acceptance_volume_baseline_multiplier)

        if has_sufficient_time and (has_sufficient_periods or has_thick_volume):
            return AcceptanceState.ACCEPTED
        elif self.time_spent_ticks_in_lvn < self.config.acceptance_min_ticks and current_bar.high > lvn_high * 1.005:
            return AcceptanceState.REJECTED
        else:
            return AcceptanceState.UNDECIDED

    def reset_engine(self):
        self.time_spent_ticks_in_lvn = 0
        self.volume_spent_in_lvn = 0.0
        self.periods_completed_in_lvn = 0


# ==============================================================================
# 4. OBJECT TRANSFORMATION ASSEMBLY LAYER (Identity Mapping Fixed)
# ==============================================================================
class AuctionObjectEngine:
    def __init__(self, tick_size: float, config: StructuralConfig):
        self.tick_size = tick_size
        self.config = config

    def compile(self, profile: VolumeProfileEngine, acceptance_state: AcceptanceState, rotation: RotationDirection) -> SessionAuctionObjects:
        poc, vah, val = profile.compute_value_structures()
        sorted_prices = sorted(profile.volume_by_price.keys())
        
        if len(sorted_prices) < 3:
            return SessionAuctionObjects(vah=vah, val=val, poc=poc, high=profile.session_high, low=profile.session_low, distributions={}, fair_value_gap=None)
            
        max_vol = max(profile.volume_by_price.values())
        hvns = []
        for i in range(1, len(sorted_prices) - 1):
            v = profile.volume_by_price[sorted_prices[i]]
            if v >= profile.volume_by_price[sorted_prices[i-1]] and v >= profile.volume_by_price[sorted_prices[i+1]] and v >= max_vol * self.config.hvn_pct:
                hvns.append(VolumeNode(sorted_prices[i], v))

        distribution_map: Dict[str, DistributionCluster] = {}
        fvg_obj = None

        if not hvns:
            # Single flat baseline topology mapped
            dist_id = f"dist_{uuid.uuid4().hex[:4]}"
            distribution_map[dist_id] = DistributionCluster(dist_id, DistributionType.SINGLE, profile.session_low, profile.session_high, poc, profile.total_volume)
            return SessionAuctionObjects(vah=vah, val=val, poc=poc, high=profile.session_high, low=profile.session_low, distributions=distribution_map, fair_value_gap=None)

        # Cluster structural groups to discover node splits
        clusters = [[hvns[0]]]
        for node in hvns[1:]:
            if node.price - clusters[-1][-1].price <= (self.tick_size * self.config.distribution_merge_ticks):
                clusters[-1].append(node)
            else:
                clusters.append([node])

        # Problem 2 Fix: Apply absolute topological identity tags (UPPER/LOWER) instead of numeric indexes
        compiled_clusters = []
        for c in clusters:
            p_low, p_high = min(n.price for n in c), max(n.price for n in c)
            peak = max(c, key=lambda x: x.volume).price
            tot_v = sum(profile.volume_by_price[p] for p in profile.volume_by_price if p_low <= p <= p_high)
            compiled_clusters.append((p_low, p_high, peak, tot_v))

        compiled_clusters.sort(key=lambda x: x[2]) # Sort ascending by peak price

        if len(compiled_clusters) == 1:
            dist_id = "DIST_SINGLE_CORE"
            distribution_map[dist_id] = DistributionCluster(dist_id, DistributionType.SINGLE, compiled_clusters[0][0], compiled_clusters[0][1], compiled_clusters[0][2], compiled_clusters[0][3])
        elif len(compiled_clusters) >= 2:
            # Map clean operational identities straight to structure schemas
            lower_data = compiled_clusters[0]
            upper_data = compiled_clusters[-1]
            
            id_lower = "DIST_LOWER_VAL"
            id_upper = "DIST_UPPER_VAL"
            
            distribution_map[id_lower] = DistributionCluster(id_lower, DistributionType.LOWER, lower_data[0], lower_data[1], lower_data[2], lower_data[3])
            distribution_map[id_upper] = DistributionCluster(id_upper, DistributionType.UPPER, upper_data[0], upper_data[1], upper_data[2], upper_data[3])
            
            # Problem 3 Fix: Re-shape FVG into an asset container holding parent IDs and tracking states
            lvn_low = distribution_map[id_lower].price_high
            lvn_high = distribution_map[id_upper].price_low
            lvn_width = lvn_high - lvn_low
            lvn_center = lvn_low + (lvn_width / 2.0)
            
            fvg_obj = FairValueGap(
                upper_dist_id=id_upper,
                lower_dist_id=id_lower,
                price_low=lvn_low,
                price_high=lvn_high,
                lvn_center=lvn_center,
                lvn_width=lvn_width,
                acceptance_state=acceptance_state,
                rotation_direction=rotation
            )

        return SessionAuctionObjects(vah=vah, val=val, poc=poc, high=profile.session_high, low=profile.session_low, distributions=distribution_map, fair_value_gap=fvg_obj)


# ==============================================================================
# 5. CORE INTEGRATION STATE ENGINE & MONITORING SESSION LAYER
# ==============================================================================
class SessionManager:
    def __init__(self, tick_size: float, config: StructuralConfig):
        self.config = config
        self.current_profile = VolumeProfileEngine(tick_size, config)
        self.object_engine = AuctionObjectEngine(tick_size, config)
        self.acceptance_engine = AcceptanceEngine(config)
        
        self.previous_objects: Optional[SessionAuctionObjects] = None
        self.current_session_id: Optional[str] = None
        self.rolling_volume_history: List[float] = []
        self.current_rotation = RotationDirection.BALANCED

    def get_baseline_volume(self) -> float:
        return sum(self.rolling_volume_history) / len(self.rolling_volume_history) if self.rolling_volume_history else 1.0

    def process_candle(self, bar: Candle) -> Tuple[SessionAuctionObjects, bool, bool]:
        is_new_session = False
        is_first_bar = False
        
        self.rolling_volume_history.append(bar.volume)
        if len(self.rolling_volume_history) > 60: self.rolling_volume_history.pop(0)
        
        if self.current_session_id is None:
            self.current_session_id = bar.session_id
            is_new_session = True
            is_first_bar = True
        elif bar.session_id != self.current_session_id:
            # Boundary crossing - extract and map historical reference structures
            self.previous_objects = self.object_engine.compile(self.current_profile, AcceptanceState.UNDECIDED, RotationDirection.BALANCED)
            self.current_profile.reset()
            self.acceptance_engine.reset_engine()
            self.current_session_id = bar.session_id
            is_new_session = True
            is_first_bar = True

        self.current_profile.integrate_bar(bar)
        
        # Dynamically evaluate rotational vector shifts
        if bar.close > bar.open: self.current_rotation = RotationDirection.ROTATING_UP
        elif bar.close < bar.open: self.current_rotation = RotationDirection.ROTATING_DOWN
        
        # Read the state of the Acceptance Engine
        vol_baseline = self.get_baseline_volume()
        
        # Establish temporary boundaries to locate current LVN structural channels
        temp_obj = self.object_engine.compile(self.current_profile, AcceptanceState.UNDECIDED, self.current_rotation)
        acc_state = AcceptanceState.UNDECIDED
        if temp_obj.fair_value_gap:
            acc_state = self.acceptance_engine.evaluate_lvn_occupancy(bar, temp_obj.fair_value_gap.price_low, temp_obj.fair_value_gap.price_high, vol_baseline)
            
        final_objects = self.object_engine.compile(self.current_profile, acc_state, self.current_rotation)
        return final_objects, is_new_session, is_first_bar


class AuctionStateEngine:
    def __init__(self):
        self._state = MarketAuctionState.OBSERVE
        self.session_structural_flags: Set[str] = set()

    @property
    def current_state(self) -> MarketAuctionState:
        return self._state

    def reset_session_flags(self):
        self.session_structural_flags.clear()
        self._state = MarketAuctionState.OBSERVE

    def transition_to(self, target: MarketAuctionState, reason: str):
        if self._state == target: return
        logger.info(f"[STATE SHIFT] {self._state.value} -> {target.value} | Structural Catalyst: {reason}")
        self._state = target

    def evaluate_evolution(self, is_first_bar: bool, bar: Candle, current_obj: SessionAuctionObjects, prior_obj: Optional[SessionAuctionObjects], config: StructuralConfig):
        if prior_obj and self._state == MarketAuctionState.OPENING_AUCTION_ROTATION:
            if current_obj.poc > prior_obj.vah or current_obj.poc < prior_obj.val:
                self.transition_to(MarketAuctionState.PRICE_DISCOVERY, "The initial opening rotation collapsed. Valuation shifted outside prior boundaries.")
                return

        if is_first_bar and prior_obj and self._state == MarketAuctionState.OBSERVE:
            if prior_obj.vah > 0 and abs(bar.open - prior_obj.vah) / prior_obj.vah <= config.opening_proximity_pct:
                self.session_structural_flags.add("OPENING_ROTATION_CONFIRMED")
                self.transition_to(MarketAuctionState.OPENING_AUCTION_ROTATION, "Auction initiated responsive rejection matching yesterday's high value edge.")
                return

        if current_obj.fair_value_gap:
            self.session_structural_flags.add("DOUBLE_DISTRIBUTION_CONFIRMED")
            self.transition_to(MarketAuctionState.DOUBLE_DISTRIBUTION, "Value profile split detected into distinct geographic clusters separated by an LVN vacuum.")
            return

        if prior_obj and self._state == MarketAuctionState.OBSERVE:
            mid = (current_obj.high + current_obj.low) / 2.0
            range_pct = (current_obj.high - current_obj.low) / mid if mid > 0 else 0.0
            if len(current_obj.distributions) <= 1 and range_pct <= config.balanced_range_max_pct:
                self.session_structural_flags.add("BALANCED_DAY_CONFIRMED")
                self.transition_to(MarketAuctionState.BALANCED_AUCTION, f"Bracket profile operating inside established ranges. Delta flat at {range_pct*100:.2f}%.")


# ==============================================================================
# 6. THE BRAIN: PROBLEM 5 IMPLEMENTATION (THE AUCTION OBSERVER)
# ==============================================================================
@dataclass
class ObserverAnalysisReport:
    state: MarketAuctionState
    session_flags: Set[str]
    current_objects: SessionAuctionObjects
    prior_objects: Optional[SessionAuctionObjects]
    current_candle: Candle
    explanation_summary: str

class AuctionObserver:
    """
    The Brain of AuctionOS. Interprets physical structural variables,
    coordinates data memory logs, and handles active playbook routing vectors.
    """
    def __init__(self):
        self.memory_log: List[Dict[str, Any]] = []

    def observe(self, state_engine: AuctionStateEngine, current_obj: SessionAuctionObjects, prior_obj: Optional[SessionAuctionObjects], bar: Candle) -> ObserverAnalysisReport:
        # 1. Identify active structural framework context
        active_state = state_engine.current_state
        flags = set(state_engine.session_structural_flags)
        
        # 2. Build detailed diagnostic memory tracking telemetry
        explanation = f"Market structure validated inside state: {active_state.value}. "
        if current_obj.fair_value_gap:
            fvg = current_obj.fair_value_gap
            explanation += f"Profile has broken into a two-tiered distribution layout. Gap acceptance vector currently registers as: {fvg.acceptance_state.value}."
        else:
            explanation += "Volume distribution is consolidating as a single unified concentration cluster."
            
        report = ObserverAnalysisReport(
            state=active_state,
            session_flags=flags,
            current_objects=current_obj,
            prior_objects=prior_obj,
            current_candle=bar,
            explanation_summary=explanation
        )
        
        # 3. Store step inside rolling system brain storage logs
        self.memory_log.append({
            "timestamp": bar.timestamp,
            "state": active_state.value,
            "explanation": explanation
        })
        return report


# ==============================================================================
# 7. THE VOICE: NEW COMPONENT IMPLEMENTATION (THE AUCTION NARRATOR)
# ==============================================================================
class AuctionNarrator:
    """
    Translates raw internal computer states, rejections, and structural parameters
    into pure, human-readable English commentary.
    """
    def generate_narrative(self, report: ObserverAnalysisReport) -> str:
        lines = ["\n[AUCTIONOS NARRATION COGNITION ENGINE]"]
        obj = report.current_objects
        fvg = obj.fair_value_gap

        # Narration Rule 1: Evaluate Opening Positioning Channels
        if report.prior_objects:
            p_obj = report.prior_objects
            if abs(report.current_candle.open - p_obj.vah) < (p_obj.vah * 0.005):
                lines.append(" -> The market opened near the upper edge of yesterday's value area high.")
            elif report.current_candle.open > p_obj.high:
                lines.append(" -> Price launched via initiative buyers completely above yesterday's high range.")

        # Narration Rule 2: Dynamic Split Distribution & FVG Translation
        if report.state == MarketAuctionState.DOUBLE_DISTRIBUTION and fvg:
            lines.append(" -> The auction has established two separate high-volume distributions.")
            lines.append(f" -> Price is interacting with a structural Low Volume Node spanning {fvg.price_low} to {fvg.price_high}.")
            
            if fvg.acceptance_state == AcceptanceState.REJECTED:
                lines.append(" -> The LVN vacuum has strictly REJECTED price. Responsive sellers have stepped in to defend value.")
            elif fvg.acceptance_state == AcceptanceState.ACCEPTED:
                lines.append(" -> Time and volume metrics confirm business is being ACCEPTED inside the gap. A new value center is forming.")
            else:
                lines.append(" -> Price is rotating through the liquidity gap. Volumetric acceptance is currently UNDECIDED.")

        # Narration Rule 3: Define Target Destinations strictly via Auction Object Nodes
        if report.state == MarketAuctionState.DOUBLE_DISTRIBUTION and fvg and "DIST_LOWER_VAL" in obj.distributions:
            lower_poc = obj.distributions["DIST_LOWER_VAL"].peak_price
            lines.append(f" -> Current Rotational Expectation Destination: Lower Distribution Core POC at ${lower_poc:.2f}.")
        elif report.state == MarketAuctionState.BALANCED_AUCTION:
            lines.append(f" -> Reversion forces active. Magnet target destination is set at the center session POC: ${obj.poc:.2f}.")

        return "\n".join(lines)


# ==============================================================================
# 8. THE PLAYBOOK LIBRARY - ENTIRELY REDESIGNED (NO % TARGETS)
# ==============================================================================
class Playbook1_OpeningAuctionRotation:
    def evaluate(self, r: ObserverAnalysisReport, broker: AbstractBrokerGateway, c: ExecutionConfig, sym: str, atm_atr: float) -> Optional[LivePositionRecord]:
        if "OPENING_ROTATION_CONFIRMED" not in r.session_flags or not r.prior_objects: return None
        if r.current_candle.volume < (r.prior_objects.high * c.exhaustion_threshold_pct * 0.001): return None

        p_obj = r.prior_objects
        direction = "SHORT" if r.current_candle.open > p_obj.poc else "LONG"
        entry = r.current_candle.close
        
        # Protective Stop Cushion calibrated using ATR Volatility
        vol_buffer = atm_atr * 1.25
        stop = (p_obj.high + vol_buffer) if direction == "SHORT" else (p_obj.low - vol_buffer)
        
        # Problem 4 Fix: Target is purely structured on structural nodes (Yesterday's core value POC)
        target = p_obj.poc

        logs = [f"Executing responsive reversion strategy targeting yesterday's structural POC node at ${target:.2f}."]
        return create_structural_record(direction, entry, stop, target, broker, c, sym, "P1_OPENING_AUCTION_ROTATION", logs)


class Playbook2_BalancedBracketReversal:
    def evaluate(self, r: ObserverAnalysisReport, broker: AbstractBrokerGateway, c: ExecutionConfig, sym: str, atm_atr: float) -> Optional[LivePositionRecord]:
        if r.state != MarketAuctionState.BALANCED_AUCTION: return None
        
        obj = r.current_objects
        direction, entry, stop, target = None, 0.0, 0.0, 0.0
        vol_buffer = atm_atr * 1.0
        logs = []

        if r.current_candle.close <= obj.vah and r.current_candle.high >= obj.vah:
            direction, entry, stop, target = "SHORT", r.current_candle.close, (obj.high + vol_buffer), obj.poc
            logs.append(f"Value High rejection. Target set strictly to structural Session POC at ${target:.2f}.")
        elif r.current_candle.close >= obj.val and r.current_candle.low <= obj.val:
            direction, entry, stop, target = "LONG", r.current_candle.close, (obj.low - vol_buffer), obj.poc
            logs.append(f"Value Low rejection. Target set strictly to structural Session POC at ${target:.2f}.")

        if not direction: return None
        return create_structural_record(direction, entry, stop, target, broker, c, sym, "P2_BALANCED_BRACKET_REVERSAL", logs)


class Playbook3_DoubleDistributionRotation:
    def evaluate(self, r: ObserverAnalysisReport, broker: AbstractBrokerGateway, c: ExecutionConfig, sym: str, atm_atr: float) -> Optional[LivePositionRecord]:
        if r.state != MarketAuctionState.DOUBLE_DISTRIBUTION or not r.current_objects.fair_value_gap: return None
        
        obj = r.current_objects
        fvg = obj.fair_value_gap
        
        # Double distribution playbooks query precise mapped topologies (UPPER/LOWER)
        if "DIST_LOWER_VAL" not in obj.distributions or "DIST_UPPER_VAL" not in obj.distributions: return None
        
        lower_dist = obj.distributions["DIST_LOWER_VAL"]
        upper_dist = obj.distributions["DIST_UPPER_VAL"]

        direction, entry, stop, target = None, 0.0, 0.0, 0.0
        vol_buffer = atm_atr * 0.75
        logs = []

        # If price tests the vacuum and suffers rejection, rotate straight to the opposite node's peak POC
        if fvg.acceptance_state == AcceptanceState.REJECTED:
            if r.current_candle.close <= fvg.price_low and r.current_candle.high >= fvg.price_low:
                direction, entry, stop, target = "SHORT", r.current_candle.close, (fvg.price_high + vol_buffer), lower_dist.peak_price
                logs.append(f"LVN rejection verified. Driving short execution toward Lower Distribution POC: ${target:.2f}")
            elif r.current_candle.close >= fvg.price_high and r.current_candle.low <= fvg.price_high:
                direction, entry, stop, target = "LONG", r.current_candle.close, (fvg.price_low - vol_buffer), upper_dist.peak_price
                logs.append(f"LVN rejection verified. Driving long execution toward Upper Distribution POC: ${target:.2f}")

        if not direction: return None
        return create_structural_record(direction, entry, stop, target, broker, c, sym, "P3_DOUBLE_DISTRIBUTION_ROTATION", logs)


# ==============================================================================
# 9. COMPONENT PERSISTENCE & SYSTEM LEDGER ADAPTER
# ==============================================================================
class StateDatabaseLedger:
    def __init__(self): self._db_mock: Dict[str, str] = {}
    def commit_record(self, record: LivePositionRecord):
        record.updated_at = time.time()
        self._db_mock[record.position_id] = json.dumps(asdict(record), cls=CustomAuctionEncoder)
    def query_active_records(self) -> List[Dict[str, Any]]:
        return [json.loads(v) for v in self._db_mock.values() if json.loads(v)["state"] != "CLOSED"]

class AbstractBrokerGateway(ABC):
    @abstractmethod
    def get_live_equity(self) -> float: pass
    @abstractmethod
    def route_exchange_order(self, order: ExchangeOrder) -> Tuple[OrderStatus, Optional[str]]: pass
    @abstractmethod
    def route_native_oco_bracket(self, pos_id: str, qty: float, stop: float, target: float, side: str) -> Tuple[OrderStatus, Optional[str]]: pass
    @abstractmethod
    def cancel_order_on_book(self, ref_id: str) -> bool: pass
    @abstractmethod
    def modify_active_bracket_risk(self, ref_id: str, new_stop: float) -> bool: pass

class MockPaperExchangeAdapter(AbstractBrokerGateway):
    def __init__(self, cash: float = 100000.0): self.cash = cash
    def get_live_equity(self) -> float: return self.cash
    def route_exchange_order(self, order: ExchangeOrder) -> Tuple[OrderStatus, Optional[str]]: return OrderStatus.SUBMITTED, f"ex_ent_{uuid.uuid4().hex[:4]}"
    def route_native_oco_bracket(self, pos_id: str, qty: float, stop: float, target: float, side: str) -> Tuple[OrderStatus, Optional[str]]: return OrderStatus.SUBMITTED, f"ex_oco_{uuid.uuid4().hex[:4]}"
    def cancel_order_on_book(self, ref_id: str) -> bool: return True
    def modify_active_bracket_risk(self, ref_id: str, new_stop: float) -> bool: return True

class CustomAuctionEncoder(json.JSONEncoder):
    def default(self, obj):
        if isinstance(obj, Enum): return obj.value
        return super().default(obj)


# ==============================================================================
# 10. RISK LIFE CYCLE CONTROLLER & TRAILING EXECUTION LAYER
# ==============================================================================
class ProductionRiskManager:
    def __init__(self, broker: AbstractBrokerGateway, db: StateDatabaseLedger, tick_size: float):
        self.broker = broker
        self.db = db
        self.tick_size = tick_size
        self.cache: Dict[str, LivePositionRecord] = {}

    def enforce_unconditional_risk_pulse(self, bar: Candle, state: MarketAuctionState, current_obj: SessionAuctionObjects):
        for pos in list(self.cache.values()):
            if pos.state != LivePositionState.OPEN: continue
            
            # Dynamic POC Trailing: Lock stops behind active, migrating high volume peaks
            if pos.direction == "SHORT" and current_obj.poc < pos.target_entry:
                buffered_poc_ceiling = current_obj.poc + (self.tick_size * 6)
                if buffered_poc_ceiling < pos.structural_stop:
                    pos.structural_stop = buffered_poc_ceiling
                    if pos.exit_bracket_order and pos.exit_bracket_order.exchange_ref_id:
                        self.broker.modify_active_bracket_risk(pos.exit_bracket_order.exchange_ref_id, pos.structural_stop)
                    self.db.commit_record(pos)
            elif pos.direction == "LONG" and current_obj.poc > pos.target_entry:
                buffered_poc_floor = current_obj.poc - (self.tick_size * 6)
                if buffered_poc_floor > pos.structural_stop:
                    pos.structural_stop = buffered_poc_floor
                    if pos.exit_bracket_order and pos.exit_bracket_order.exchange_ref_id:
                        self.broker.modify_active_bracket_risk(pos.exit_bracket_order.exchange_ref_id, pos.structural_stop)
                    self.db.commit_record(pos)

            if state == MarketAuctionState.PRICE_DISCOVERY:
                logger.critical(f"[CIRCUIT BREAKER ACCELERATION] Core auction thesis collapsed into full discovery mode. Forcing market stop execution out of position {pos.position_id}.")
                if pos.exit_bracket_order and pos.exit_bracket_order.exchange_ref_id:
                    self.broker.cancel_order_on_book(pos.exit_bracket_order.exchange_ref_id)
                pos.state = LivePositionState.CLOSED
                pos.close_reason = "EXCHANGE EXECUTED PROTECTIVE STRUCTURAL STOP"
                self.db.commit_record(pos)

    def process_websocket_execution_event(self, order_id: str, status_event: str):
        for pos in list(self.cache.values()):
            if pos.state == LivePositionState.CLOSED: continue
            if pos.state == LivePositionState.PENDING_ENTRY and pos.entry_order.exchange_ref_id == order_id and status_event == "FILLED":
                pos.state = LivePositionState.OPEN
                side = "SELL" if pos.direction == "LONG" else "BUY"
                status, ref = self.broker.route_native_oco_bracket(pos.position_id, pos.allocated_quantity, pos.structural_stop, pos.structural_target, side)
                pos.exit_bracket_order = ExchangeOrder(f"brk_{uuid.uuid4().hex[:4]}", pos.symbol, "OCO_BRACKET", side, pos.structural_stop, pos.allocated_quantity, status, ref)
                self.db.commit_record(pos)
                return
            if pos.state == LivePositionState.OPEN and pos.exit_bracket_order and pos.exit_bracket_order.exchange_ref_id == order_id:
                if status_event in ["OCO_STOP_HIT", "OCO_TARGET_HIT"]:
                    pos.state = LivePositionState.CLOSED
                    pos.close_reason = "EXCHANGE LIQUIDATION CLOSED"
                    self.db.commit_record(pos)
                return


def create_structural_record(side: str, ent: float, stp: float, tgt: float, b: AbstractBrokerGateway, c: ExecutionConfig, sym: str, pid: str, reasoning: List[str]) -> Optional[LivePositionRecord]:
    r_dist = abs(ent - stp)
    if r_dist <= 0 or ent <= 0: return None
    fraction = max(c.min_risk_pct, min((r_dist / ent), c.max_risk_pct))
    qty = (b.get_live_equity() * fraction) / r_dist
    eo = ExchangeOrder(f"ord_{uuid.uuid4().hex[:6]}", sym, "LIMIT", "BUY" if side == "LONG" else "SELL", ent, qty)
    return LivePositionRecord(f"pos_{uuid.uuid4().hex[:6]}", pid, sym, side, LivePositionState.UNINITIALIZED, ent, stp, tgt, qty, eo)


# ==============================================================================
# 11. CENTRAL RUNTIME INTELLIGENCE ENGINE
# ==============================================================================
class AuctionOS_Runtime_Engine:
    def __init__(self, tick_size: float, s_config: StructuralConfig, e_config: ExecutionConfig):
        self.s_config = s_config
        self.e_config = e_config
        self.db = StateDatabaseLedger()
        self.broker = MockPaperExchangeAdapter()
        
        self.session_manager = SessionManager(tick_size, s_config)
        self.volatility_engine = VolatilityEngine(period=s_config.atr_period)
        self.ase = AuctionStateEngine()
        
        # Problem 5 & Unique Feature Integration
        self.observer = AuctionObserver()
        self.narrator = AuctionNarrator()
        
        self.prm = ProductionRiskManager(self.broker, self.db, tick_size)
        self.playbooks = [
            Playbook1_OpeningAuctionRotation(),
            Playbook2_BalancedBracketReversal(),
            Playbook3_DoubleDistributionRotation()
        ]

    def warmup_bar(self, bar: Candle):
        """Silently spins up historical memory arrays with ZERO trade entries or execution leaks."""
        self.volatility_engine.update(bar)
        current_objects, is_new_session, is_first_bar = self.session_manager.process_candle(bar)
        if is_new_session: self.ase.reset_session_flags()
        self.ase.evaluate_evolution(is_first_bar, bar, current_objects, self.session_manager.previous_objects, self.s_config)
        _ = self.observer.observe(self.ase, current_objects, self.session_manager.previous_objects, bar)

    def register_realtime_candle_event(self, bar: Candle, symbol: str):
        """Processes continuous market flow ticks through the live operational stack."""
        atr_value = self.volatility_engine.update(bar)
        current_objects, is_new_session, is_first_bar = self.session_manager.process_candle(bar)
        
        if is_new_session: self.ase.reset_session_flags()
            
        self.prm.enforce_unconditional_risk_pulse(bar, self.ase.current_state, current_objects)
        self.ase.evaluate_evolution(is_first_bar, bar, current_objects, self.session_manager.previous_objects, self.s_config)
        
        # Brain Evaluation & Narration Output Trigger
        report = self.observer.observe(self.ase, current_objects, self.session_manager.previous_objects, bar)
        narrative_output = self.narrator.generate_narrative(report)
        print(narrative_output)
        
        has_active_allocations = any(p.state != LivePositionState.CLOSED for p in self.prm.cache.values())
        if not has_active_allocations:
            for playbook in self.playbooks:
                plan = playbook.evaluate(report, self.broker, self.e_config, symbol, atr_value)
                if plan:
                    status, ex_id = self.broker.route_exchange_order(plan.entry_order)
                    plan.entry_order.status = status
                    plan.entry_order.exchange_ref_id = ex_id
                    plan.state = LivePositionState.PENDING_ENTRY
                    self.db.commit_record(plan)
                    self.prm.cache[plan.position_id] = plan
                    break


# ==============================================================================
# 12. RUNTIME SIMULATION ENVIRONMENT EXECUTOR
# ==============================================================================
if __name__ == "__main__":
    print("=== INITIALIZING AUCTIONOS V4.0 STRUCTURAL SYSTEM REBOOT ===")
    engine = AuctionOS_Runtime_Engine(tick_size=0.50, s_config=StructuralConfig(), e_config=ExecutionConfig())
    
    historical_raw_feed = []
    
    # Yesterday's Base History (Simulating footprint delta rows for LTF reconstruction)
    for t in range(24):
        fake_footprint = [(63000.0 + (i * 5), 2000.0) for i in range(10)]
        historical_raw_feed.append(Candle(f"Prev_Hr_{t}", "SESSION_JULY_05", 63000.0, 63500.0, 62900.0, 63400.0, 20000, sub_footprint_deltas=fake_footprint))
        
    # Today's Live Active Series
    today_fp_1 = [(63400.0 + (i * 10), 5000.0) for i in range(15)]
    today_fp_2 = [(62000.0 + (i * 10), 8000.0) for i in range(15)]
    
    historical_raw_feed.extend([
        Candle("00:00_UTC_Open", "SESSION_JULY_06", 63410.0, 63600.0, 63300.0, 63350.0, 75000, sub_footprint_deltas=today_fp_1),
        Candle("00:30_UTC_Drive", "SESSION_JULY_06", 63350.0, 63800.0, 61900.0, 62100.0, 120000, sub_footprint_deltas=today_fp_2),
        Candle("01:00_UTC_Reject", "SESSION_JULY_06", 62100.0, 62300.0, 61800.0, 61950.0, 90000)
    ])

    active_sess = historical_raw_feed[-1].session_id
    split_idx = next(i for i, c in enumerate(historical_raw_feed) if c.session_id == active_sess)
    
    # Execute Context-Rich Architecture Split Warmup Pass
    for b in historical_raw_feed[:split_idx]:
        engine.warmup_bar(b)
        
    print("\n=== SYSTEM WARMUP COMPLETE: TRANSITIONING TO ACTIVE REALTIME AUCTION MONITORING ===")
    for count, candle_tick in enumerate(historical_raw_feed[split_idx:]):
        engine.register_realtime_candle_event(candle_tick, "BTC_USDT")