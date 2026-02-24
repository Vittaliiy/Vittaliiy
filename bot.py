import argparse
import asyncio
import contextlib
import gzip
import json
import logging
import zlib
import time
import re
from dataclasses import dataclass, field
from typing import Any, Dict, Optional

import ccxt
import pandas as pd
import websockets
import yaml


BINGX_WS_URL = "wss://open-api-swap.bingx.com/swap-market"
PROTECTIVE_ORDER_TYPES = {"STOP_MARKET", "TAKE_PROFIT_MARKET", "TRAILING_STOP_MARKET"}


@dataclass
class RiskToggle:
    enabled: bool
    percent: float


@dataclass
class RiskConfig:
    stop_loss: RiskToggle
    take_profit: RiskToggle
    trailing_stop: RiskToggle


@dataclass
class StrategyConfig:
    symbols: list[str]
    timeframe: str
    ema_fast: int
    ema_slow: int
    order_size_usdt: float
    poll_interval_sec: int
    dry_run: bool
    use_websocket: bool = False
    websocket_reconnect_sec: int = 5
    ws_client_ping_sec: int = 15
    ws_recv_timeout_sec: int = 40
    ws_fallback_to_polling: bool = True
    ws_min_stable_sec: int = 90
    fetch_retries: int = 3
    fetch_retry_delay_sec: float = 1.5
    auto_adjust_to_min_amount: bool = True
    lot_increase_after_loss_enabled: bool = True
    lot_increase_step: float = 1.0
    lot_increase_max_multiplier: float = 3.0
    exchange_order_disabled_cooldown_sec: int = 300


@dataclass
class ExchangeConfig:
    api_key: str
    secret: str
    password: str
    sandbox: bool
    default_type: str
    conditional_order_params: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    conditional_order_required_params: list[str] = field(default_factory=list)
    position_mode: str = "oneway"  # oneway | hedge
    request_timeout_sec: float = 10.0


@dataclass
class PositionState:
    side: str
    amount: float
    entry_price: float
    protection_order_ids: list[str] = field(default_factory=list)


@dataclass
class SymbolRuntime:
    position: Optional[PositionState] = None
    size_multiplier: float = 1.0
    entry_blocked_until_ts: float = 0.0
    last_exchange_closed_side: Optional[str] = None


@dataclass
class BotConfig:
    exchange: ExchangeConfig
    strategy: StrategyConfig
    risk: RiskConfig


class BingxEmaReverseBot:
    def __init__(self, config: BotConfig):
        self.config = config
        self.exchange = ccxt.bingx(
            {
                "apiKey": config.exchange.api_key,
                "secret": config.exchange.secret,
                "password": config.exchange.password,
                "enableRateLimit": True,
                "timeout": int(config.exchange.request_timeout_sec * 1000),
                "options": {"defaultType": config.exchange.default_type},
            }
        )
        if config.exchange.sandbox:
            self.exchange.set_sandbox_mode(True)

        self.runtime: Dict[str, SymbolRuntime] = {
            symbol: SymbolRuntime() for symbol in config.strategy.symbols
        }
        self.ws_symbol_map: Dict[str, str] = {
            self._to_ws_symbol(symbol): symbol for symbol in config.strategy.symbols
        }
        self.last_processed_candle_ts: Dict[str, int] = {}

        self.validate_config()

    def validate_config(self):
        if self.config.strategy.ema_fast >= self.config.strategy.ema_slow:
            raise ValueError("strategy.ema_fast должен быть меньше strategy.ema_slow")

        if self.config.exchange.position_mode not in {"oneway", "hedge"}:
            raise ValueError("exchange.position_mode должен быть oneway|hedge")

        if self.config.risk.trailing_stop.enabled and self.config.risk.trailing_stop.percent <= 0:
            raise ValueError("risk.trailing_stop.percent должен быть > 0")

        if self.config.strategy.lot_increase_step <= 0:
            raise ValueError("strategy.lot_increase_step должен быть > 0")
        if self.config.strategy.lot_increase_max_multiplier < 1:
            raise ValueError("strategy.lot_increase_max_multiplier должен быть >= 1")
        required = self.config.exchange.conditional_order_required_params
        per_type_params = self.config.exchange.conditional_order_params
        enabled_types = []
        if self.config.risk.stop_loss.enabled:
            enabled_types.append("stop_loss")
        if self.config.risk.take_profit.enabled:
            enabled_types.append("take_profit")
        if self.config.risk.trailing_stop.enabled:
            enabled_types.append("trailing_stop")

        for order_key in enabled_types:
            params = per_type_params.get(order_key, {})
            missing = [key for key in required if key not in params]
            if missing:
                raise ValueError(
                    f"Для {order_key} отсутствуют обязательные conditional params: {missing}. "
                    "Добавьте их в exchange.conditional_order_params"
                )

    @staticmethod
    def _is_timestamp_invalid_error(exc: Exception) -> bool:
        return "timestamp is invalid" in str(exc).lower()

    @staticmethod
    def _is_order_temporarily_disabled_error(exc: Exception) -> bool:
        text = str(exc).lower()
        return "orders are temporarily disabled" in text or "api orders are temporarily disabled" in text

    @staticmethod
    def _extract_min_order_amount_from_error(exc: Exception) -> Optional[float]:
        # Пример BingX: "The minimum order amount is 13.828 ALLO."
        message = str(exc)
        match = re.search(r"minimum order amount is\s*([0-9]*\.?[0-9]+)", message, flags=re.IGNORECASE)
        if not match:
            return None
        try:
            return float(match.group(1))
        except (TypeError, ValueError):
            return None

    def _fetch_positions_resilient(self, symbol: str):
        try:
            return self.exchange.fetch_positions([symbol])
        except Exception as exc:
            if not self._is_timestamp_invalid_error(exc):
                raise
            logging.warning("%s timestamp invalid, syncing server time and retrying fetch_positions", symbol)
            self.exchange.load_time_difference()
            return self.exchange.fetch_positions([symbol])

    def _to_ws_symbol(self, symbol: str) -> str:
        return symbol.split(":")[0].replace("/", "-")

    def _to_ws_interval(self, timeframe: str) -> str:
        mapping = {
            "1m": "1min",
            "3m": "3min",
            "5m": "5min",
            "15m": "15min",
            "30m": "30min",
            "1h": "1hour",
            "2h": "2hour",
            "4h": "4hour",
            "6h": "6hour",
            "8h": "8hour",
            "12h": "12hour",
            "1d": "1day",
        }
        if timeframe not in mapping:
            raise ValueError(f"Timeframe {timeframe} не поддерживается WS mapping")
        return mapping[timeframe]

    def fetch_candles(self, symbol: str, limit: int = 200) -> pd.DataFrame:
        retries = max(1, int(self.config.strategy.fetch_retries))
        delay = max(0.0, float(self.config.strategy.fetch_retry_delay_sec))
        for attempt in range(1, retries + 1):
            try:
                ohlcv = self.exchange.fetch_ohlcv(symbol, timeframe=self.config.strategy.timeframe, limit=limit)
                return pd.DataFrame(ohlcv, columns=["timestamp", "open", "high", "low", "close", "volume"])
            except ccxt.RequestTimeout as exc:
                if attempt >= retries:
                    raise
                logging.warning(
                    "%s fetch_ohlcv timeout (attempt %s/%s): %s. retry in %.1fs",
                    symbol,
                    attempt,
                    retries,
                    exc,
                    delay,
                )
                time.sleep(delay)

    def compute_signal(self, df: pd.DataFrame) -> Optional[str]:
        if len(df) < max(self.config.strategy.ema_fast, self.config.strategy.ema_slow) + 2:
            return None
        close = df["close"]
        ema_fast = close.ewm(span=self.config.strategy.ema_fast, adjust=False).mean()
        ema_slow = close.ewm(span=self.config.strategy.ema_slow, adjust=False).mean()

        prev_fast, curr_fast = ema_fast.iloc[-2], ema_fast.iloc[-1]
        prev_slow, curr_slow = ema_slow.iloc[-2], ema_slow.iloc[-1]

        if prev_fast <= prev_slow and curr_fast > curr_slow:
            return "long"
        if prev_fast >= prev_slow and curr_fast < curr_slow:
            return "short"
        return None

    def compute_trend_side(self, df: pd.DataFrame) -> Optional[str]:
        if len(df) < max(self.config.strategy.ema_fast, self.config.strategy.ema_slow) + 1:
            return None
        close = df["close"]
        ema_fast = close.ewm(span=self.config.strategy.ema_fast, adjust=False).mean().iloc[-1]
        ema_slow = close.ewm(span=self.config.strategy.ema_slow, adjust=False).mean().iloc[-1]
        if ema_fast > ema_slow:
            return "long"
        if ema_fast < ema_slow:
            return "short"
        return None

    def usdt_to_amount(self, symbol: str, usdt_size: float, price: float) -> float:
        market = self.exchange.market(symbol)
        raw_amount = usdt_size / price

        min_amount_limit = market.get("limits", {}).get("amount", {}).get("min")
        min_required = float(min_amount_limit) if min_amount_limit else 0.0

        precision_amount = market.get("precision", {}).get("amount")
        if precision_amount is not None:
            try:
                precision_value = float(precision_amount)
                if precision_value > 0:
                    if (
                        precision_value >= 1
                        and float(precision_value).is_integer()
                        and self.exchange.precisionMode == ccxt.DECIMAL_PLACES
                    ):
                        precision_step = 10 ** (-int(precision_value))
                    else:
                        precision_step = precision_value
                    min_required = max(min_required, precision_step)
            except (TypeError, ValueError):
                pass

        def _adjust_to_required(required_amount: float) -> float:
            adjusted = float(self.exchange.amount_to_precision(symbol, required_amount * 1.0000001))
            return adjusted if adjusted >= required_amount else required_amount

        if min_required and raw_amount < min_required:
            if self.config.strategy.auto_adjust_to_min_amount:
                adjusted_amount = _adjust_to_required(min_required)
                estimated_cost = adjusted_amount * price
                logging.warning(
                    "%s calculated amount %s is below minimum required amount %s. Using %s (estimated notional %.6f)",
                    symbol,
                    raw_amount,
                    min_required,
                    adjusted_amount,
                    estimated_cost,
                )
                return adjusted_amount
            raise ValueError(f"Amount {raw_amount} < minimum required amount {min_required} for {symbol}")

        try:
            amount_float = float(self.exchange.amount_to_precision(symbol, raw_amount))
        except ccxt.InvalidOrder:
            if self.config.strategy.auto_adjust_to_min_amount and min_required > 0:
                adjusted_amount = _adjust_to_required(min_required)
                estimated_cost = adjusted_amount * price
                logging.warning(
                    "%s amount %s is below exchange precision requirement %s. Using %s (estimated notional %.6f)",
                    symbol,
                    raw_amount,
                    min_required,
                    adjusted_amount,
                    estimated_cost,
                )
                return adjusted_amount
            raise

        if min_required and amount_float < min_required:
            if self.config.strategy.auto_adjust_to_min_amount:
                adjusted_amount = _adjust_to_required(min_required)
                estimated_cost = adjusted_amount * price
                logging.warning(
                    "%s calculated amount %s is below minimum required amount %s after precision rounding. Using %s (estimated notional %.6f)",
                    symbol,
                    amount_float,
                    min_required,
                    adjusted_amount,
                    estimated_cost,
                )
                return adjusted_amount
            raise ValueError(f"Amount {amount_float} < minimum required amount {min_required} for {symbol}")

        return amount_float

    def _entry_position_side(self, direction: str) -> str:
        return "LONG" if direction == "long" else "SHORT"

    def _position_params(self, position_side: Optional[str] = None, reduce_only: bool = False) -> Dict[str, Any]:
        params: Dict[str, Any] = {}
        if self.config.exchange.position_mode == "hedge":
            if position_side is None:
                raise ValueError("position_side обязателен для hedge mode")
            # На BingX hedge mode поле reduceOnly не принимается.
            params["positionSide"] = position_side
        else:
            params["reduceOnly"] = reduce_only
        return params

    def place_market_order(
        self,
        symbol: str,
        side: str,
        amount: float,
        reduce_only: bool = False,
        position_side: Optional[str] = None,
    ):
        params = self._position_params(position_side=position_side, reduce_only=reduce_only)
        if self.config.strategy.dry_run:
            logging.info("[DRY RUN] %s market %s amount=%s params=%s", symbol, side, amount, params)
            return {"id": "dry-market", "filled": amount, "amount": amount}
        return self.exchange.create_order(symbol, "market", side, amount, None, params)

    def get_filled_amount(self, symbol: str, order: dict, expected_amount: float) -> float:
        filled = order.get("filled")
        if filled is not None and float(filled) > 0:
            return float(filled)

        order_id = order.get("id")
        if order_id and not self.config.strategy.dry_run:
            try:
                fetched = self.exchange.fetch_order(order_id, symbol)
                fetched_filled = fetched.get("filled")
                if fetched_filled is not None and float(fetched_filled) > 0:
                    return float(fetched_filled)
            except Exception as exc:
                logging.warning("Не удалось fetch_order для %s: %s", order_id, exc)

        logging.warning("Используется расчетный объем %s, filled недоступен", expected_amount)
        return expected_amount

    def get_conditional_params(self, config_key: str) -> Dict[str, Any]:
        return dict(self.config.exchange.conditional_order_params.get(config_key, {}))

    def place_protection_order(
        self,
        symbol: str,
        side: str,
        amount: float,
        order_type: str,
        config_key: str,
        trigger_price: Optional[float] = None,
        callback_rate: Optional[float] = None,
        position_side: Optional[str] = None,
    ) -> Optional[str]:
        params = self._position_params(position_side=position_side, reduce_only=True)
        params.update(self.get_conditional_params(config_key))
        if trigger_price is not None:
            params["triggerPrice"] = self.exchange.price_to_precision(symbol, trigger_price)
        if callback_rate is not None:
            # callbackRate на BingX задается в процентах (0.2 => 0.2%).
            params["callbackRate"] = callback_rate
            # priceRate в части аккаунтов BingX ожидается как доля (0.002 => 0.2%).
            # Не перетираем вручную заданный priceRate из config.
            if "priceRate" not in params:
                params["priceRate"] = callback_rate / 100

        if self.config.strategy.dry_run:
            logging.info("[DRY RUN] %s %s side=%s amount=%s params=%s", symbol, order_type, side, amount, params)
            return f"dry-{order_type.lower()}"

        order = self.exchange.create_order(symbol, order_type, side, amount, None, params)
        return str(order["id"])

    def place_protective_orders(self, symbol: str, state: PositionState):
        close_side = "sell" if state.side == "long" else "buy"
        position_side = self._entry_position_side(state.side)
        created_ids: list[str] = []

        if self.config.risk.stop_loss.enabled:
            sl = self.config.risk.stop_loss
            sl_price = state.entry_price * (1 - sl.percent / 100) if state.side == "long" else state.entry_price * (1 + sl.percent / 100)
            order_id = self.place_protection_order(symbol, close_side, state.amount, "STOP_MARKET", "stop_loss", trigger_price=sl_price, position_side=position_side)
            if order_id:
                created_ids.append(order_id)

        if self.config.risk.take_profit.enabled:
            tp = self.config.risk.take_profit
            tp_price = state.entry_price * (1 + tp.percent / 100) if state.side == "long" else state.entry_price * (1 - tp.percent / 100)
            order_id = self.place_protection_order(symbol, close_side, state.amount, "TAKE_PROFIT_MARKET", "take_profit", trigger_price=tp_price, position_side=position_side)
            if order_id:
                created_ids.append(order_id)

        if self.config.risk.trailing_stop.enabled:
            tr = self.config.risk.trailing_stop
            try:
                order_id = self.place_protection_order(
                    symbol,
                    close_side,
                    state.amount,
                    "TRAILING_STOP_MARKET",
                    "trailing_stop",
                    callback_rate=tr.percent,
                    trigger_price=state.entry_price,
                    position_side=position_side,
                )
                if order_id:
                    created_ids.append(order_id)
            except Exception as exc:
                logging.warning("%s trailing-stop was not placed: %s", symbol, exc)

        state.protection_order_ids = created_ids
        if created_ids:
            logging.info("%s protective orders: %s", symbol, created_ids)

    def sync_protective_orders(self, symbol: str, state: PositionState):
        if self.config.strategy.dry_run:
            return
        try:
            open_orders = self.exchange.fetch_open_orders(symbol)
        except Exception as exc:
            logging.warning("Не удалось fetch_open_orders для %s: %s", symbol, exc)
            return

        close_side = "sell" if state.side == "long" else "buy"
        synced_ids: list[str] = []
        for order in open_orders:
            order_type = str(order.get("type", "")).upper()
            order_side = str(order.get("side", "")).lower()
            if order_type in PROTECTIVE_ORDER_TYPES and order_side == close_side:
                oid = order.get("id")
                if oid is not None:
                    synced_ids.append(str(oid))

        state.protection_order_ids = synced_ids

    def cancel_stale_protective_orders(self, symbol: str):
        if self.config.strategy.dry_run:
            return
        try:
            open_orders = self.exchange.fetch_open_orders(symbol)
        except Exception as exc:
            logging.warning("Failed to fetch open orders for stale cleanup %s: %s", symbol, exc)
            return

        for order in open_orders:
            order_type = str(order.get("type", "")).upper()
            if order_type not in PROTECTIVE_ORDER_TYPES:
                continue
            oid = order.get("id")
            if oid is None:
                continue
            try:
                self.exchange.cancel_order(str(oid), symbol)
                logging.info("%s canceled stale protective order %s (%s)", symbol, oid, order_type)
            except Exception as exc:
                logging.warning("Failed to cancel stale protective order %s for %s: %s", oid, symbol, exc)

    def cancel_protective_orders(self, symbol: str, state: PositionState):
        for order_id in state.protection_order_ids:
            try:
                if self.config.strategy.dry_run:
                    logging.info("[DRY RUN] cancel order %s for %s", order_id, symbol)
                else:
                    self.exchange.cancel_order(order_id, symbol)
            except Exception as exc:
                logging.warning("Failed to cancel protective order %s for %s: %s", order_id, symbol, exc)
        state.protection_order_ids = []

    def _update_size_multiplier_after_close(self, symbol: str, state: PositionState, close_price: Optional[float]):
        if not self.config.strategy.lot_increase_after_loss_enabled:
            return
        runtime = self.runtime[symbol]
        if close_price is None or close_price <= 0 or state.entry_price <= 0:
            logging.warning("%s close result unknown, lot multiplier unchanged=%s", symbol, runtime.size_multiplier)
            return

        was_loss = close_price < state.entry_price if state.side == "long" else close_price > state.entry_price
        if was_loss:
            runtime.size_multiplier = min(
                self.config.strategy.lot_increase_max_multiplier,
                runtime.size_multiplier + self.config.strategy.lot_increase_step,
            )
            logging.info("%s closed with loss. Next lot multiplier=%.4f", symbol, runtime.size_multiplier)
        else:
            runtime.size_multiplier = 1.0
            logging.info("%s closed with profit/breakeven. Lot multiplier reset to 1.0", symbol)

    def close_position(self, symbol: str, state: PositionState, reference_price: Optional[float] = None):
        self.cancel_protective_orders(symbol, state)
        close_side = "sell" if state.side == "long" else "buy"
        close_order = self.place_market_order(symbol, close_side, state.amount, reduce_only=True, position_side=self._entry_position_side(state.side))
        close_price = reference_price
        if isinstance(close_order, dict):
            raw_price = close_order.get("average") or close_order.get("price")
            if raw_price is not None:
                try:
                    close_price = float(raw_price)
                except (TypeError, ValueError):
                    pass
        self._update_size_multiplier_after_close(symbol, state, close_price)
        logging.info("%s closed %s amount=%s", symbol, state.side, state.amount)

    def open_position(self, symbol: str, direction: str, price: float) -> bool:
        runtime = self.runtime[symbol]
        now = time.time()
        if runtime.entry_blocked_until_ts > now:
            wait_sec = int(runtime.entry_blocked_until_ts - now)
            logging.warning("%s entry temporarily blocked for %ss due to exchange order restriction", symbol, wait_sec)
            return False

        multiplier = runtime.size_multiplier if self.config.strategy.lot_increase_after_loss_enabled else 1.0
        expected_usdt = self.config.strategy.order_size_usdt * multiplier
        expected_amount = self.usdt_to_amount(symbol, expected_usdt, price)
        order_side = "buy" if direction == "long" else "sell"

        try:
            order = self.place_market_order(symbol, order_side, expected_amount, reduce_only=False, position_side=self._entry_position_side(direction))
        except ccxt.ExchangeError as exc:
            if self._is_order_temporarily_disabled_error(exc):
                runtime.entry_blocked_until_ts = time.time() + self.config.strategy.exchange_order_disabled_cooldown_sec
                logging.warning(
                    "%s exchange temporarily disabled new orders. Block entries for %ss",
                    symbol,
                    self.config.strategy.exchange_order_disabled_cooldown_sec,
                )
                return False

            min_from_error = self._extract_min_order_amount_from_error(exc)
            if min_from_error is not None:
                adjusted_amount = float(self.exchange.amount_to_precision(symbol, min_from_error))
                if adjusted_amount > expected_amount:
                    logging.warning(
                        "%s exchange requires higher min amount %s (was %s). Retrying entry once.",
                        symbol,
                        adjusted_amount,
                        expected_amount,
                    )
                    order = self.place_market_order(
                        symbol,
                        order_side,
                        adjusted_amount,
                        reduce_only=False,
                        position_side=self._entry_position_side(direction),
                    )
                    expected_amount = adjusted_amount
                else:
                    raise
            else:
                raise

        actual_amount = self.get_filled_amount(symbol, order, expected_amount)

        state = PositionState(side=direction, amount=actual_amount, entry_price=price)
        runtime.last_exchange_closed_side = None
        self.runtime[symbol].position = state
        self.place_protective_orders(symbol, state)
        logging.info("%s opened %s amount=%s entry=%s lot_multiplier=%.4f", symbol, direction, actual_amount, price, multiplier)
        return True

    def refresh_position_from_exchange(self, symbol: str):
        if self.config.strategy.dry_run:
            return
        runtime = self.runtime[symbol]
        try:
            positions = self._fetch_positions_resilient(symbol)
        except Exception as exc:
            logging.warning("Failed to fetch positions for %s: %s", symbol, exc)
            return

        active = next((p for p in positions if float(p.get("contracts") or 0) > 0), None)
        if active is None:
            if runtime.position is not None:
                runtime.last_exchange_closed_side = runtime.position.side
                logging.info("%s position closed on exchange.", symbol)
                close_price = None
                try:
                    ticker = self.exchange.fetch_ticker(symbol)
                    if ticker.get("last") is not None:
                        close_price = float(ticker["last"])
                except Exception as exc:
                    logging.warning("Failed to fetch ticker for close result %s: %s", symbol, exc)
                self._update_size_multiplier_after_close(symbol, runtime.position, close_price)
            runtime.position = None
            self.cancel_stale_protective_orders(symbol)
            return

        side = str(active.get("side", "")).lower()
        if side not in {"long", "short"}:
            return

        amount = float(active.get("contracts") or 0)
        entry_price = float(active.get("entryPrice") or active.get("entry_price") or 0)
        prev_ids = runtime.position.protection_order_ids if runtime.position else []
        runtime.position = PositionState(side=side, amount=amount, entry_price=entry_price, protection_order_ids=prev_ids)
        self.sync_protective_orders(symbol, runtime.position)

    def tick_symbol(self, symbol: str):
        self.refresh_position_from_exchange(symbol)
        df = self.fetch_candles(symbol)
        current_price = float(df.iloc[-1]["close"])
        signal = self.compute_signal(df)
        trend_side = self.compute_trend_side(df)
        runtime = self.runtime[symbol]
        position = runtime.position

        if position is None:
            if signal is not None:
                self.open_position(symbol, signal, current_price)
                return
            if runtime.last_exchange_closed_side and trend_side and trend_side != runtime.last_exchange_closed_side:
                logging.info(
                    "%s reopening after exchange close: trend switched %s -> %s",
                    symbol,
                    runtime.last_exchange_closed_side,
                    trend_side,
                )
                self.open_position(symbol, trend_side, current_price)
            return

        if signal is not None and signal != position.side:
            self.close_position(symbol, position, reference_price=current_price)
            runtime.position = None
            self.open_position(symbol, signal, current_price)
            return

        # Fallback: если обратное пересечение случилось между неудачными тиками
        # (например, из-за кратковременного timeout), синхронизируемся с текущей
        # стороной EMA, чтобы не застревать в противоположной позиции.
        if signal is not None and trend_side and trend_side != position.side:
            logging.warning(
                "%s signal-cross missed, realigning position from %s to %s",
                symbol,
                position.side,
                trend_side,
            )
            self.close_position(symbol, position, reference_price=current_price)
            runtime.position = None
            self.open_position(symbol, trend_side, current_price)

    def _extract_candle_ts(self, payload: Any) -> Optional[int]:
        if isinstance(payload, list) and payload:
            payload = payload[-1]
        if isinstance(payload, dict):
            for key in ("T", "t", "timestamp", "time"):
                if key in payload:
                    try:
                        return int(payload[key])
                    except (TypeError, ValueError):
                        return None
        return None

    def _is_closed_candle(self, payload: Any) -> bool:
        if isinstance(payload, list) and payload:
            payload = payload[-1]
        if isinstance(payload, dict) and "x" in payload:
            return bool(payload.get("x"))
        return False


    def _parse_ws_message(self, raw: Any) -> Optional[dict]:
        text: Optional[str] = None

        if isinstance(raw, bytes):
            for decoder in (
                lambda b: gzip.decompress(b).decode("utf-8"),
                lambda b: zlib.decompress(b).decode("utf-8"),
                lambda b: zlib.decompress(b, -zlib.MAX_WBITS).decode("utf-8"),
                lambda b: b.decode("utf-8"),
            ):
                try:
                    text = decoder(raw)
                    break
                except Exception:
                    continue
            if text is None:
                logging.debug("WS payload decode failed (binary frame)")
                return None
        elif isinstance(raw, str):
            text = raw
        else:
            logging.debug("Unsupported WS payload type: %s", type(raw))
            return None

        text = text.strip()
        if not text:
            return None

        if text.lower() == "ping":
            return {"ping": int(time.time() * 1000)}

        try:
            return json.loads(text)
        except json.JSONDecodeError:
            logging.debug("Non-JSON WS payload ignored: %s", text[:120])
            return None

    async def _ws_client_heartbeat(self, ws):
        while True:
            try:
                await ws.send(json.dumps({"ping": int(time.time() * 1000)}))
            except Exception:
                return
            await asyncio.sleep(self.config.strategy.ws_client_ping_sec)

    async def run_websocket(self):
        interval = self._to_ws_interval(self.config.strategy.timeframe)
        short_disconnect_streak = 0

        while True:
            heartbeat_task = None
            connected_at = time.time()
            try:
                async with websockets.connect(
                    BINGX_WS_URL,
                    ping_interval=10,
                    ping_timeout=20,
                    close_timeout=5,
                    max_queue=2048,
                ) as ws:
                    connected_at = time.time()
                    for ws_symbol in self.ws_symbol_map:
                        await ws.send(
                            json.dumps(
                                {
                                    "id": f"ema-{ws_symbol}",
                                    "reqType": "sub",
                                    "dataType": f"{ws_symbol}@kline_{interval}",
                                }
                            )
                        )
                    logging.info("WebSocket connected: %s", list(self.ws_symbol_map.keys()))

                    heartbeat_task = asyncio.create_task(self._ws_client_heartbeat(ws))

                    while True:
                        try:
                            raw = await asyncio.wait_for(
                                ws.recv(), timeout=self.config.strategy.ws_recv_timeout_sec
                            )
                        except asyncio.TimeoutError:
                            await ws.send(json.dumps({"ping": int(time.time() * 1000)}))
                            continue

                        message = self._parse_ws_message(raw)
                        if not message:
                            continue

                        if "ping" in message:
                            await ws.send(json.dumps({"pong": message["ping"]}))
                            continue

                        data_type = str(message.get("dataType", ""))
                        if "@kline_" not in data_type:
                            continue

                        symbol = self.ws_symbol_map.get(data_type.split("@", 1)[0])
                        if symbol is None:
                            continue

                        payload = message.get("data")
                        if not self._is_closed_candle(payload):
                            continue

                        candle_ts = self._extract_candle_ts(payload)
                        if candle_ts is not None and self.last_processed_candle_ts.get(symbol) == candle_ts:
                            continue
                        if candle_ts is not None:
                            self.last_processed_candle_ts[symbol] = candle_ts

                        try:
                            self.tick_symbol(symbol)
                        except Exception as exc:
                            logging.exception("WS tick failed for %s: %s", symbol, exc)

            except Exception as exc:
                lived_sec = time.time() - connected_at
                if lived_sec < self.config.strategy.ws_min_stable_sec:
                    short_disconnect_streak += 1
                else:
                    short_disconnect_streak = 0

                logging.warning(
                    "WebSocket disconnected: %s. lived %.1fs, short_streak=%s. reconnect in %ss",
                    exc,
                    lived_sec,
                    short_disconnect_streak,
                    self.config.strategy.websocket_reconnect_sec,
                )
                if self.config.strategy.ws_fallback_to_polling and short_disconnect_streak >= 5:
                    logging.warning("WS unstable for multiple short sessions. Switching to polling mode.")
                    self.run_polling()
                    return
                await asyncio.sleep(self.config.strategy.websocket_reconnect_sec)
            finally:
                if heartbeat_task:
                    heartbeat_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await heartbeat_task

    def run_polling(self):
        while True:
            for symbol in self.config.strategy.symbols:
                try:
                    self.tick_symbol(symbol)
                except Exception as exc:
                    logging.exception("Tick failed for %s: %s", symbol, exc)
            time.sleep(self.config.strategy.poll_interval_sec)

    def run(self):
        mode = "websocket" if self.config.strategy.use_websocket else "polling"
        logging.info("Starting bot symbols=%s timeframe=%s mode=%s", self.config.strategy.symbols, self.config.strategy.timeframe, mode)
        if self.config.strategy.use_websocket:
            asyncio.run(self.run_websocket())
        else:
            self.run_polling()


def load_config(path: str) -> BotConfig:
    with open(path, "r", encoding="utf-8") as f:
        raw = yaml.safe_load(f)

    exchange = ExchangeConfig(**raw["exchange"])
    strategy = StrategyConfig(**raw["strategy"])
    risk = RiskConfig(
        stop_loss=RiskToggle(**raw["risk"]["stop_loss"]),
        take_profit=RiskToggle(**raw["risk"]["take_profit"]),
        trailing_stop=RiskToggle(**raw["risk"]["trailing_stop"]),
    )
    return BotConfig(exchange=exchange, strategy=strategy, risk=risk)


def parse_args():
    parser = argparse.ArgumentParser(description="BingX EMA Reverse Bot")
    parser.add_argument("--config", default="config.yaml", help="Path to YAML config")
    parser.add_argument("--log-level", default="INFO", help="Logging level")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    logging.basicConfig(level=getattr(logging, args.log_level.upper(), logging.INFO), format="%(asctime)s [%(levelname)s] %(message)s")
    config = load_config(args.config)
    bot = BingxEmaReverseBot(config)
    bot.run()
