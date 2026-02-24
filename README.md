# BingX EMA Reverse Bot

Бот для BingX, который:

- открывает позицию по сигналу пересечения EMA;
- при обратном пересечении закрывает текущую позицию и открывает противоположную;
- выставляет `stop-loss`, `take-profit` и `trailing-stop` как защитные ордера через API;
- поддерживает 2 режима: `polling` и `websocket`;
- синхронизирует защитные ордера после refresh/рестарта.

## Установка

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp config.example.yaml config.yaml
```

## Запуск

```bash
python bot.py --config config.yaml
```

## Что исправлено для production-устойчивости

1. **Синхронизация защитных ордеров после refresh/рестарта**  
   При обновлении позиции с биржи бот отдельно получает `open_orders` и восстанавливает `protection_order_ids`, чтобы при развороте корректно отменять старые защитные ордера.

2. **Защита от дублей сигналов в WS**  
   В WS режиме бот реагирует только на закрытую свечу (`x=true`) и дополнительно дедуплицирует обработку по timestamp свечи.

3. **Проверка фактического исполнения входа**  
   После рыночного входа бот берет `filled` из ответа ордера (или через `fetch_order`) и ставит защитные ордера по фактическому объему.

4. **Явная валидация параметров условных ордеров**  
   Добавлен блок `exchange.conditional_order_params` + `exchange.conditional_order_required_params`.
   Если вы укажете обязательные ключи, бот проверит их наличие для каждого включенного типа защиты (`stop_loss/take_profit/trailing_stop`) на старте.

5. **Устойчивость к API timeout при получении свечей**  
   Для `fetch_ohlcv` добавлены повторы при `RequestTimeout`, а timeout API вынесен в конфиг (`exchange.request_timeout_sec`).

6. **Fallback при пропуске сигнала разворота**  
   Если из-за кратковременных сбоев/таймаутов бот пропустил момент пересечения и текущая позиция расходится с актуальной EMA-направленностью, бот принудительно выравнивает позицию (закрывает и открывает в сторону текущего тренда EMA).

## Конфиг условных ордеров

```yaml
exchange:
  conditional_order_params:
    stop_loss:
      # пример: positionSide: LONG
    take_profit: {}
    trailing_stop: {}
  conditional_order_required_params:
    - positionSide
```

Если `positionSide` обязателен у вас на BingX, добавьте его в каждый включенный тип (`stop_loss`, `take_profit`, `trailing_stop`).


## WS стабильность (новые настройки)

- `strategy.ws_client_ping_sec`: как часто бот отправляет client ping.
- `strategy.ws_recv_timeout_sec`: таймаут ожидания входящего WS сообщения.
- `strategy.ws_fallback_to_polling`: если WS часто рвется, бот автоматически переключится на polling.
- `strategy.ws_min_stable_sec`: соединение считается "коротким", если отвалилось быстрее этого времени; после серии коротких сессий включается fallback.

## HTTP/API устойчивость (новые настройки)

- `exchange.request_timeout_sec`: таймаут HTTP-запросов к BingX через ccxt (в секундах).
- `strategy.fetch_retries`: количество попыток `fetch_ohlcv` при `RequestTimeout`.
- `strategy.fetch_retry_delay_sec`: пауза между повторными попытками `fetch_ohlcv`.
- `strategy.auto_adjust_to_min_amount`: если расчетный объём меньше биржевого `min amount`, бот автоматически использует минимально допустимый объём вместо ошибки.
- `strategy.lot_increase_after_loss_enabled`: после убыточной сделки следующий вход увеличивается по множителю.
- `strategy.lot_increase_step`: шаг роста множителя после убытка (пример: `1.0` => 1x, 2x, 3x...).
- `strategy.lot_increase_max_multiplier`: верхний предел множителя лота; после прибыльной/безубыточной сделки множитель сбрасывается на `1.0`.
- `strategy.exchange_order_disabled_cooldown_sec`: пауза перед повторными попытками входа, если BingX временно отключил API-ордера в условиях высокой волатильности.


## Hedge mode (PositionSide)

Если на BingX включен Hedge mode, укажите в `config.yaml`:

```yaml
exchange:
  default_type: "swap"
  position_mode: "hedge"
```

Бот автоматически добавит `positionSide=LONG/SHORT` для рыночных и защитных ордеров. В hedge mode параметр `reduceOnly` не отправляется (BingX его отклоняет), закрытие происходит комбинацией `side + positionSide`. Это устраняет ошибки API вида `In the Hedge mode, the 'PositionSide' field can only be set to LONG or SHORT` и `In the Hedge mode, the 'ReduceOnly' field can not be filled`.


## Примечание по trailing-stop на BingX

Для `TRAILING_STOP_MARKET` BingX в некоторых аккаунтах требует поле `Price` или `PriceRate`. Бот отправляет `callbackRate` как процент (`0.2` = `0.2%`) и `priceRate` как долю (`0.002` = `0.2%`), чтобы корректно работать на разных типах аккаунтов. Если биржа всё равно отклоняет trailing-ордер, бот продолжает работу с доступными защитами (SL/TP). При необходимости можно отключить trailing через `risk.trailing_stop.enabled: false`.


## Очистка зависших защитных ордеров

Если позиция закрылась на стороне биржи (например, сработал один из защитных ордеров), бот при следующем тике проверяет открытые ордера по символу и отменяет оставшиеся защитные (stale) ордера, чтобы они не блокировали дальнейшие входы.
