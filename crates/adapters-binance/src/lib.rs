use std::collections::BTreeMap;

use anyhow::Context;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use domain::traits::{ExecutionVenue, MarketDataFeed};
use domain::types::{BookTicker, Kline, OrderAck, OrderRequest, PositionSnapshot, Side, Timeframe};
use domain::{DomainError, DomainResult};
use futures::StreamExt;
use hmac::{Hmac, Mac};
use reqwest::header::{HeaderMap, HeaderValue};
use reqwest::Client;
use serde::Deserialize;
use sha2::Sha256;
use tokio::sync::mpsc;
use tokio::time::Duration;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{info, warn};

type HmacSha256 = Hmac<Sha256>;

#[derive(Clone)]
pub struct BinanceAdapter {
    client: Client,
    base_url: String,
    ws_base_url: String,
    api_key: Option<String>,
    api_secret: Option<String>,
    symbol: String,
}

#[derive(Debug, Clone)]
pub struct OpenStopOrder {
    pub order_id: String,
    pub stop_price: f64,
    pub close_side: Side,
}

impl BinanceAdapter {
    pub fn new(
        base_url: String,
        ws_base_url: String,
        api_key: Option<String>,
        api_secret: Option<String>,
        symbol: String,
    ) -> Self {
        Self {
            client: Client::new(),
            base_url,
            ws_base_url,
            api_key,
            api_secret,
            symbol,
        }
    }

    pub async fn stream_5m_klines(&self, symbol: &str) -> DomainResult<mpsc::Receiver<Kline>> {
        self.spawn_kline_stream(symbol, "5m").await
    }

    pub async fn stream_1h_klines(&self, symbol: &str) -> DomainResult<mpsc::Receiver<Kline>> {
        self.spawn_kline_stream(symbol, "1h").await
    }

    pub async fn stream_book_ticker(
        &self,
        symbol: &str,
    ) -> DomainResult<mpsc::Receiver<BookTicker>> {
        let stream_name = format!("{}@bookTicker", symbol.to_lowercase());
        let ws_url = self.ws_url(&stream_name);
        let (tx, rx) = mpsc::channel(2048);
        tokio::spawn(async move {
            loop {
                let Ok((ws, _)) = connect_async(&ws_url).await else {
                    warn!("bookTicker websocket connection failed; retrying");
                    tokio::time::sleep(Duration::from_secs(3)).await;
                    continue;
                };
                let (_, mut read) = ws.split();
                while let Some(msg) = read.next().await {
                    let payload = match msg {
                        Ok(Message::Text(t)) => Some(t.to_string()),
                        Ok(Message::Binary(b)) => String::from_utf8(b.to_vec()).ok(),
                        Ok(Message::Close(_)) => break,
                        Ok(_) => None,
                        Err(e) => {
                            warn!("bookTicker websocket read error: {e}");
                            break;
                        }
                    };
                    let Some(text) = payload else {
                        continue;
                    };
                    if let Some(ticker) = parse_book_ticker_message(&text) {
                        if tx.send(ticker).await.is_err() {
                            return;
                        }
                    }
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
        Ok(rx)
    }

    pub async fn stream_user_fills(&self) -> DomainResult<mpsc::Receiver<UserFillEvent>> {
        let listen_key = self.start_listen_key().await?;
        let (tx, rx) = mpsc::channel(2048);
        self.spawn_listen_key_keepalive(listen_key.clone());
        let ws_url = {
            let base = self.ws_base_url.trim_end_matches('/');
            format!("{base}/ws/{listen_key}")
        };
        tokio::spawn(async move {
            loop {
                let Ok((ws, _)) = connect_async(&ws_url).await else {
                    warn!("user-data websocket connection failed; retrying");
                    tokio::time::sleep(Duration::from_secs(3)).await;
                    continue;
                };
                let (_, mut read) = ws.split();
                while let Some(msg) = read.next().await {
                    let payload = match msg {
                        Ok(Message::Text(t)) => Some(t.to_string()),
                        Ok(Message::Binary(b)) => String::from_utf8(b.to_vec()).ok(),
                        Ok(Message::Close(_)) => break,
                        Ok(_) => None,
                        Err(e) => {
                            warn!("user-data websocket read error: {e}");
                            break;
                        }
                    };
                    let Some(text) = payload else {
                        continue;
                    };
                    if let Some(fill) = parse_user_fill_message(&text) {
                        if tx.send(fill).await.is_err() {
                            return;
                        }
                    }
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
        Ok(rx)
    }

    async fn spawn_kline_stream(
        &self,
        symbol: &str,
        interval: &str,
    ) -> DomainResult<mpsc::Receiver<Kline>> {
        let stream_name = format!("{}@kline_{}", symbol.to_lowercase(), interval);
        let ws_url = self.ws_url(&stream_name);
        let interval_label = interval.to_string();
        let (tx, rx) = mpsc::channel(2048);
        tokio::spawn(async move {
            loop {
                let Ok((ws, _)) = connect_async(&ws_url).await else {
                    warn!(
                        "kline websocket connection failed for interval {}; retrying",
                        interval_label
                    );
                    tokio::time::sleep(Duration::from_secs(3)).await;
                    continue;
                };
                let (_, mut read) = ws.split();
                while let Some(msg) = read.next().await {
                    let payload = match msg {
                        Ok(Message::Text(t)) => Some(t.to_string()),
                        Ok(Message::Binary(b)) => String::from_utf8(b.to_vec()).ok(),
                        Ok(Message::Close(_)) => break,
                        Ok(_) => None,
                        Err(e) => {
                            warn!("kline websocket read error: {e}");
                            break;
                        }
                    };
                    let Some(text) = payload else {
                        continue;
                    };
                    if let Some(kline) = parse_kline_message(&text) {
                        if tx.send(kline).await.is_err() {
                            return;
                        }
                    }
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
        Ok(rx)
    }

    fn ws_url(&self, stream_name: &str) -> String {
        let base = self.ws_base_url.trim_end_matches('/');
        format!("{base}/ws/{stream_name}")
    }

    pub async fn enforce_isolated_margin_and_leverage(
        &self,
        symbol: &str,
        leverage: u32,
    ) -> DomainResult<()> {
        self.set_margin_type_isolated(symbol).await?;
        self.set_leverage(symbol, leverage).await?;
        self.verify_margin_and_leverage(symbol, leverage).await
    }

    async fn set_margin_type_isolated(&self, symbol: &str) -> DomainResult<()> {
        let mut params = BTreeMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        params.insert("marginType".to_string(), "ISOLATED".to_string());
        let query = self.signed_query(params)?;
        let url = format!("{}/fapi/v1/marginType", self.base_url);
        let headers = self.auth_headers()?;
        let resp = self
            .client
            .post(url)
            .headers(headers)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(query)
            .send()
            .await
            .map_err(|e| DomainError::External(format!("set margin type failed: {e}")))?;
        if resp.status().is_success() {
            return Ok(());
        }
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        if let Ok(payload) = serde_json::from_str::<serde_json::Value>(&body) {
            if payload.get("code").and_then(|v| v.as_i64()) == Some(-4046) {
                return Ok(());
            }
        }
        Err(DomainError::External(format!(
            "set isolated margin failed status={} body={}",
            status, body
        )))
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> DomainResult<()> {
        let mut params = BTreeMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        params.insert("leverage".to_string(), leverage.to_string());
        let query = self.signed_query(params)?;
        let url = format!("{}/fapi/v1/leverage", self.base_url);
        let headers = self.auth_headers()?;
        let payload = self
            .client
            .post(url)
            .headers(headers)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(query)
            .send()
            .await
            .map_err(|e| DomainError::External(format!("set leverage failed: {e}")))?
            .error_for_status()
            .map_err(|e| DomainError::External(format!("set leverage status failed: {e}")))?
            .json::<serde_json::Value>()
            .await
            .map_err(|e| DomainError::External(format!("set leverage parse failed: {e}")))?;
        let applied = value_as_u32(payload.get("leverage")).unwrap_or(0);
        if applied != leverage {
            return Err(DomainError::External(format!(
                "set leverage mismatch: expected {} got {}",
                leverage, applied
            )));
        }
        Ok(())
    }

    async fn verify_margin_and_leverage(&self, symbol: &str, leverage: u32) -> DomainResult<()> {
        let mut params = BTreeMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        let query = self.signed_query(params)?;
        let url = format!("{}/fapi/v2/positionRisk?{query}", self.base_url);
        let headers = self.auth_headers()?;
        let rows = self
            .client
            .get(url)
            .headers(headers)
            .send()
            .await
            .map_err(|e| DomainError::External(format!("positionRisk verify request failed: {e}")))?
            .error_for_status()
            .map_err(|e| DomainError::External(format!("positionRisk verify status failed: {e}")))?
            .json::<Vec<serde_json::Value>>()
            .await
            .map_err(|e| DomainError::External(format!("positionRisk verify parse failed: {e}")))?;
        let row = rows
            .iter()
            .find(|r| r.get("symbol").and_then(|v| v.as_str()) == Some(symbol))
            .ok_or_else(|| {
                DomainError::External(format!("positionRisk verify missing symbol row {symbol}"))
            })?;
        let margin_type = row
            .get("marginType")
            .and_then(|v| v.as_str())
            .unwrap_or_default();
        if !margin_type.eq_ignore_ascii_case("isolated") {
            return Err(DomainError::External(format!(
                "margin type verify failed: expected ISOLATED got {}",
                margin_type
            )));
        }
        let applied_leverage = value_as_u32(row.get("leverage")).unwrap_or(0);
        if applied_leverage != leverage {
            return Err(DomainError::External(format!(
                "leverage verify failed: expected {} got {}",
                leverage, applied_leverage
            )));
        }
        Ok(())
    }

    pub async fn cancel_all_orders(&self, symbol: &str) -> DomainResult<()> {
        let mut params = BTreeMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        let query = self.signed_query(params)?;
        let url = format!("{}/fapi/v1/allOpenOrders?{query}", self.base_url);
        let headers = self.auth_headers()?;
        self.client
            .delete(url)
            .headers(headers)
            .send()
            .await
            .map_err(|e| DomainError::External(format!("cancel all orders request failed: {e}")))?
            .error_for_status()
            .map_err(|e| DomainError::External(format!("cancel all orders status failed: {e}")))?;
        Ok(())
    }

    pub async fn place_reduce_only_stop_market_close_position(
        &self,
        symbol: &str,
        close_side: Side,
        stop_price: f64,
    ) -> DomainResult<OrderAck> {
        let side = match close_side {
            Side::Long => "BUY",
            Side::Short => "SELL",
        };
        let mut params = BTreeMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        params.insert("side".to_string(), side.to_string());
        params.insert("type".to_string(), "STOP_MARKET".to_string());
        params.insert("stopPrice".to_string(), stop_price.to_string());
        params.insert("closePosition".to_string(), "true".to_string());
        params.insert("workingType".to_string(), "CONTRACT_PRICE".to_string());
        params.insert("newOrderRespType".to_string(), "RESULT".to_string());
        let query = self.signed_query(params)?;
        let url = format!("{}/fapi/v1/order", self.base_url);
        let headers = self.auth_headers()?;
        let resp = self
            .client
            .post(url)
            .headers(headers)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(query)
            .send()
            .await
            .map_err(|e| DomainError::External(format!("place stop-market failed: {e}")))?
            .error_for_status()
            .map_err(|e| DomainError::External(format!("stop-market status failed: {e}")))?
            .json::<serde_json::Value>()
            .await
            .map_err(|e| DomainError::External(format!("stop-market parse failed: {e}")))?;
        let order_id = resp
            .get("orderId")
            .and_then(|v| v.as_i64())
            .context("missing orderId")
            .map_err(|e| DomainError::External(e.to_string()))?
            .to_string();
        Ok(OrderAck {
            order_id,
            symbol: symbol.to_string(),
            side: close_side,
            quantity: 0.0,
            price: stop_price,
            maker_intent: false,
        })
    }

    async fn fetch_open_orders(&self, symbol: &str) -> DomainResult<Vec<serde_json::Value>> {
        let mut params = BTreeMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        let query = self.signed_query(params)?;
        let url = format!("{}/fapi/v1/openOrders?{query}", self.base_url);
        let headers = self.auth_headers()?;
        self.client
            .get(url)
            .headers(headers)
            .send()
            .await
            .map_err(|e| DomainError::External(format!("openOrders request failed: {e}")))?
            .error_for_status()
            .map_err(|e| DomainError::External(format!("openOrders status failed: {e}")))?
            .json::<Vec<serde_json::Value>>()
            .await
            .map_err(|e| DomainError::External(format!("openOrders parse failed: {e}")))
    }

    pub async fn find_close_position_stop_order(
        &self,
        symbol: &str,
        close_side: Side,
    ) -> DomainResult<Option<OpenStopOrder>> {
        let side_text = match close_side {
            Side::Long => "BUY",
            Side::Short => "SELL",
        };
        let rows = self.fetch_open_orders(symbol).await?;
        for row in rows {
            let order_type = row.get("type").and_then(|v| v.as_str()).unwrap_or_default();
            if order_type != "STOP_MARKET" {
                continue;
            }
            let close_position = value_as_bool(row.get("closePosition")).unwrap_or(false);
            if !close_position {
                continue;
            }
            let side = row.get("side").and_then(|v| v.as_str()).unwrap_or_default();
            if side != side_text {
                continue;
            }
            let order_id = if let Some(x) = row.get("orderId").and_then(|v| v.as_i64()) {
                x.to_string()
            } else if let Some(s) = row.get("orderId").and_then(|v| v.as_str()) {
                s.to_string()
            } else {
                continue;
            };
            let stop_price = value_as_f64(row.get("stopPrice")).unwrap_or(0.0);
            if stop_price <= 0.0 {
                continue;
            }
            return Ok(Some(OpenStopOrder {
                order_id,
                stop_price,
                close_side,
            }));
        }
        Ok(None)
    }

    pub async fn load_funding_history(
        &self,
        symbol: &str,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> DomainResult<Vec<(DateTime<Utc>, f64)>> {
        let mut start = from.timestamp_millis();
        let end = to.timestamp_millis();
        let mut out = Vec::new();
        while start < end {
            let url = format!(
                "{}/fapi/v1/fundingRate?symbol={}&startTime={}&endTime={}&limit=1000",
                self.base_url, symbol, start, end
            );
            let rows = self
                .client
                .get(url)
                .send()
                .await
                .map_err(|e| DomainError::External(format!("fundingRate request failed: {e}")))?
                .error_for_status()
                .map_err(|e| DomainError::External(format!("fundingRate status failed: {e}")))?
                .json::<Vec<FundingRateRow>>()
                .await
                .map_err(|e| DomainError::External(format!("fundingRate parse failed: {e}")))?;
            if rows.is_empty() {
                break;
            }
            let mut last_time = start;
            for row in rows {
                let ts = DateTime::<Utc>::from_timestamp_millis(row.funding_time)
                    .ok_or_else(|| DomainError::External("invalid funding time".to_string()))?;
                let rate = row
                    .funding_rate
                    .parse::<f64>()
                    .map_err(|e| DomainError::External(format!("invalid funding rate: {e}")))?;
                out.push((ts, rate));
                last_time = row.funding_time;
            }
            start = last_time + 1;
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(out)
    }

    pub async fn place_reduce_only_ioc_limit(
        &self,
        request: OrderRequest,
    ) -> DomainResult<OrderAck> {
        let side = match request.side {
            Side::Long => "BUY",
            Side::Short => "SELL",
        };
        let client_id = format!("EXIT_{}", Utc::now().timestamp_millis());
        let mut params = BTreeMap::new();
        params.insert("symbol".to_string(), request.symbol.clone());
        params.insert("side".to_string(), side.to_string());
        params.insert("type".to_string(), "LIMIT".to_string());
        params.insert("timeInForce".to_string(), "IOC".to_string());
        params.insert("quantity".to_string(), request.quantity.to_string());
        params.insert("price".to_string(), request.price.to_string());
        params.insert("reduceOnly".to_string(), "true".to_string());
        params.insert("newClientOrderId".to_string(), client_id);
        params.insert("newOrderRespType".to_string(), "RESULT".to_string());
        let query = self.signed_query(params)?;
        let url = format!("{}/fapi/v1/order", self.base_url);
        let headers = self.auth_headers()?;
        let resp = self
            .client
            .post(url)
            .headers(headers)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(query)
            .send()
            .await
            .map_err(|e| DomainError::External(format!("place reduce-only IOC failed: {e}")))?
            .error_for_status()
            .map_err(|e| DomainError::External(format!("reduce-only IOC status failed: {e}")))?
            .json::<serde_json::Value>()
            .await
            .map_err(|e| DomainError::External(format!("reduce-only IOC parse failed: {e}")))?;

        let order_id = resp
            .get("orderId")
            .and_then(|v| v.as_i64())
            .context("missing orderId")
            .map_err(|e| DomainError::External(e.to_string()))?
            .to_string();
        Ok(OrderAck {
            order_id,
            symbol: request.symbol,
            side: request.side,
            quantity: request.quantity,
            price: request.price,
            maker_intent: false,
        })
    }

    pub async fn place_reduce_only_market(&self, request: OrderRequest) -> DomainResult<OrderAck> {
        let side = match request.side {
            Side::Long => "BUY",
            Side::Short => "SELL",
        };
        let mut params = BTreeMap::new();
        params.insert("symbol".to_string(), request.symbol.clone());
        params.insert("side".to_string(), side.to_string());
        params.insert("type".to_string(), "MARKET".to_string());
        params.insert("quantity".to_string(), request.quantity.to_string());
        params.insert("reduceOnly".to_string(), "true".to_string());
        params.insert("newOrderRespType".to_string(), "RESULT".to_string());
        let query = self.signed_query(params)?;
        let url = format!("{}/fapi/v1/order", self.base_url);
        let headers = self.auth_headers()?;
        let resp = self
            .client
            .post(url)
            .headers(headers)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(query)
            .send()
            .await
            .map_err(|e| DomainError::External(format!("place reduce-only market failed: {e}")))?
            .error_for_status()
            .map_err(|e| DomainError::External(format!("reduce-only market status failed: {e}")))?
            .json::<serde_json::Value>()
            .await
            .map_err(|e| DomainError::External(format!("reduce-only market parse failed: {e}")))?;

        let order_id = resp
            .get("orderId")
            .and_then(|v| v.as_i64())
            .context("missing orderId")
            .map_err(|e| DomainError::External(e.to_string()))?
            .to_string();
        let fill_price = value_as_f64(resp.get("avgPrice")).unwrap_or(request.price);
        Ok(OrderAck {
            order_id,
            symbol: request.symbol,
            side: request.side,
            quantity: request.quantity,
            price: fill_price,
            maker_intent: false,
        })
    }

    async fn start_listen_key(&self) -> DomainResult<String> {
        let url = format!("{}/fapi/v1/listenKey", self.base_url);
        let headers = self.auth_headers()?;
        let resp = self
            .client
            .post(url)
            .headers(headers)
            .send()
            .await
            .map_err(|e| DomainError::External(format!("listenKey create failed: {e}")))?
            .error_for_status()
            .map_err(|e| DomainError::External(format!("listenKey create status failed: {e}")))?
            .json::<ListenKeyResponse>()
            .await
            .map_err(|e| DomainError::External(format!("listenKey parse failed: {e}")))?;
        Ok(resp.listen_key)
    }

    fn spawn_listen_key_keepalive(&self, listen_key: String) {
        let client = self.client.clone();
        let base_url = self.base_url.clone();
        let api_key = self.api_key.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(30 * 60)).await;
                let Some(key) = &api_key else {
                    warn!("listenKey keepalive skipped: missing api key");
                    continue;
                };
                let mut headers = HeaderMap::new();
                let Ok(header_val) = HeaderValue::from_str(key) else {
                    warn!("listenKey keepalive skipped: invalid api key header");
                    continue;
                };
                headers.insert("X-MBX-APIKEY", header_val);
                let url = format!("{}/fapi/v1/listenKey", base_url);
                if let Err(e) = client
                    .put(url)
                    .headers(headers)
                    .query(&[("listenKey", listen_key.as_str())])
                    .send()
                    .await
                {
                    warn!("listenKey keepalive request failed: {e}");
                }
            }
        });
    }

    fn signed_query(&self, mut params: BTreeMap<String, String>) -> DomainResult<String> {
        let ts = Utc::now().timestamp_millis();
        params.insert("timestamp".to_string(), ts.to_string());
        params.insert("recvWindow".to_string(), "5000".to_string());
        let query = params
            .iter()
            .map(|(k, v)| format!("{k}={}", urlencoding::encode(v)))
            .collect::<Vec<_>>()
            .join("&");

        let Some(secret) = &self.api_secret else {
            return Err(DomainError::External(
                "missing BINANCE_API_SECRET for signed endpoint".to_string(),
            ));
        };
        let mut mac = HmacSha256::new_from_slice(secret.as_bytes())
            .map_err(|e| DomainError::External(format!("invalid HMAC key: {e}")))?;
        mac.update(query.as_bytes());
        let signature = hex::encode(mac.finalize().into_bytes());
        Ok(format!("{query}&signature={signature}"))
    }

    fn auth_headers(&self) -> DomainResult<HeaderMap> {
        let Some(key) = &self.api_key else {
            return Err(DomainError::External(
                "missing BINANCE_API_KEY for signed endpoint".to_string(),
            ));
        };
        let mut headers = HeaderMap::new();
        headers.insert(
            "X-MBX-APIKEY",
            HeaderValue::from_str(key)
                .map_err(|e| DomainError::External(format!("invalid api key header: {e}")))?,
        );
        Ok(headers)
    }
}

#[async_trait]
impl MarketDataFeed for BinanceAdapter {
    async fn subscribe_5m_klines(&self, symbol: &str) -> DomainResult<()> {
        info!(
            "subscribe_5m_klines invoked for {symbol}; use stream_5m_klines for event consumption"
        );
        Ok(())
    }

    async fn subscribe_1h_klines(&self, symbol: &str) -> DomainResult<()> {
        info!(
            "subscribe_1h_klines invoked for {symbol}; use stream_1h_klines for event consumption"
        );
        Ok(())
    }

    async fn subscribe_book_ticker(&self, symbol: &str) -> DomainResult<()> {
        info!(
            "subscribe_book_ticker invoked for {symbol}; use stream_book_ticker for event consumption"
        );
        Ok(())
    }

    async fn poll_open_interest(
        &self,
        symbol: &str,
        interval_minutes: u32,
    ) -> DomainResult<Vec<(DateTime<Utc>, f64)>> {
        let period = match interval_minutes {
            5 => "5m",
            15 => "15m",
            30 => "30m",
            60 => "1h",
            _ => "5m",
        };
        let url = format!(
            "{}/futures/data/openInterestHist?symbol={}&period={}&limit=200",
            self.base_url, symbol, period
        );
        let rows = self
            .client
            .get(url)
            .send()
            .await
            .map_err(|e| DomainError::External(format!("openInterestHist request failed: {e}")))?
            .error_for_status()
            .map_err(|e| DomainError::External(format!("openInterestHist status failed: {e}")))?
            .json::<Vec<OpenInterestHistRow>>()
            .await
            .map_err(|e| DomainError::External(format!("openInterestHist parse failed: {e}")))?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let ts = DateTime::<Utc>::from_timestamp_millis(row.timestamp)
                .ok_or_else(|| DomainError::External("invalid OI timestamp".to_string()))?;
            let oi = row
                .sum_open_interest
                .parse::<f64>()
                .map_err(|e| DomainError::External(format!("invalid OI value: {e}")))?;
            out.push((ts, oi));
        }
        Ok(out)
    }

    async fn poll_funding_rate(&self, symbol: &str) -> DomainResult<f64> {
        let url = format!("{}/fapi/v1/premiumIndex?symbol={symbol}", self.base_url);
        let payload = self
            .client
            .get(url)
            .send()
            .await
            .map_err(|e| DomainError::External(format!("premiumIndex request failed: {e}")))?
            .error_for_status()
            .map_err(|e| DomainError::External(format!("premiumIndex status failed: {e}")))?
            .json::<PremiumIndexResponse>()
            .await
            .map_err(|e| DomainError::External(format!("premiumIndex parse failed: {e}")))?;
        payload
            .last_funding_rate
            .parse::<f64>()
            .map_err(|e| DomainError::External(format!("invalid funding rate: {e}")))
    }

    async fn load_historical(
        &self,
        symbol: &str,
        timeframe: Timeframe,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> DomainResult<Vec<Kline>> {
        let interval = match timeframe {
            Timeframe::M5 => "5m",
            Timeframe::H1 => "1h",
        };
        let mut start = from.timestamp_millis();
        let end = to.timestamp_millis();
        let mut bars = Vec::new();

        while start < end {
            let url = format!(
                "{}/fapi/v1/klines?symbol={}&interval={}&startTime={}&endTime={}&limit=1500",
                self.base_url, symbol, interval, start, end
            );
            let payload = self
                .client
                .get(url)
                .send()
                .await
                .map_err(|e| DomainError::External(format!("kline request failed: {e}")))?
                .error_for_status()
                .map_err(|e| DomainError::External(format!("kline status failed: {e}")))?
                .json::<Vec<Vec<serde_json::Value>>>()
                .await
                .map_err(|e| DomainError::External(format!("kline parse failed: {e}")))?;

            if payload.is_empty() {
                break;
            }

            let mut last_close_ms = start;
            for row in payload {
                let open_ms = row.first().and_then(|v| v.as_i64()).ok_or_else(|| {
                    DomainError::External("malformed kline open time".to_string())
                })?;
                let open_time = DateTime::<Utc>::from_timestamp_millis(open_ms)
                    .ok_or_else(|| DomainError::External("invalid kline open time".to_string()))?;
                let close_ms = row.get(6).and_then(|v| v.as_i64()).ok_or_else(|| {
                    DomainError::External("malformed kline close time".to_string())
                })?;
                let close_time = DateTime::<Utc>::from_timestamp_millis(close_ms)
                    .ok_or_else(|| DomainError::External("invalid kline close time".to_string()))?;
                last_close_ms = close_ms;
                let parse = |idx: usize| -> DomainResult<f64> {
                    row.get(idx)
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| DomainError::External(format!("missing kline field {idx}")))?
                        .parse::<f64>()
                        .map_err(|e| {
                            DomainError::External(format!("invalid kline field {idx}: {e}"))
                        })
                };
                bars.push(Kline {
                    symbol: symbol.to_string(),
                    open_time,
                    close_time,
                    open: parse(1)?,
                    high: parse(2)?,
                    low: parse(3)?,
                    close: parse(4)?,
                    volume: parse(5)?,
                });
            }
            start = last_close_ms + 1;
        }
        Ok(bars)
    }
}

#[async_trait]
impl ExecutionVenue for BinanceAdapter {
    async fn place_post_only_limit(&self, request: OrderRequest) -> DomainResult<OrderAck> {
        let side = match request.side {
            Side::Long => "BUY",
            Side::Short => "SELL",
        };
        let mut params = BTreeMap::new();
        params.insert("symbol".to_string(), request.symbol.clone());
        params.insert("side".to_string(), side.to_string());
        params.insert("type".to_string(), "LIMIT".to_string());
        params.insert("timeInForce".to_string(), "GTX".to_string());
        params.insert("quantity".to_string(), request.quantity.to_string());
        params.insert("price".to_string(), request.price.to_string());
        params.insert("newOrderRespType".to_string(), "RESULT".to_string());
        let query = self.signed_query(params)?;
        let url = format!("{}/fapi/v1/order", self.base_url);
        let headers = self.auth_headers()?;
        let resp = self
            .client
            .post(url)
            .headers(headers)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(query)
            .send()
            .await
            .map_err(|e| DomainError::External(format!("place post-only order failed: {e}")))?
            .error_for_status()
            .map_err(|e| DomainError::External(format!("post-only order status failed: {e}")))?
            .json::<serde_json::Value>()
            .await
            .map_err(|e| DomainError::External(format!("post-only order parse failed: {e}")))?;

        let order_id = resp
            .get("orderId")
            .and_then(|v| v.as_i64())
            .context("missing orderId")
            .map_err(|e| DomainError::External(e.to_string()))?
            .to_string();
        Ok(OrderAck {
            order_id,
            symbol: request.symbol,
            side: request.side,
            quantity: request.quantity,
            price: request.price,
            maker_intent: true,
        })
    }

    async fn place_ioc_limit(
        &self,
        request: OrderRequest,
        _slippage_cap_bps: f64,
    ) -> DomainResult<OrderAck> {
        let side = match request.side {
            Side::Long => "BUY",
            Side::Short => "SELL",
        };
        let mut params = BTreeMap::new();
        params.insert("symbol".to_string(), request.symbol.clone());
        params.insert("side".to_string(), side.to_string());
        params.insert("type".to_string(), "LIMIT".to_string());
        params.insert("timeInForce".to_string(), "IOC".to_string());
        params.insert("quantity".to_string(), request.quantity.to_string());
        params.insert("price".to_string(), request.price.to_string());
        params.insert("newOrderRespType".to_string(), "RESULT".to_string());
        let query = self.signed_query(params)?;
        let url = format!("{}/fapi/v1/order", self.base_url);
        let headers = self.auth_headers()?;
        let resp = self
            .client
            .post(url)
            .headers(headers)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(query)
            .send()
            .await
            .map_err(|e| DomainError::External(format!("place IOC order failed: {e}")))?
            .error_for_status()
            .map_err(|e| DomainError::External(format!("IOC order status failed: {e}")))?
            .json::<serde_json::Value>()
            .await
            .map_err(|e| DomainError::External(format!("IOC order parse failed: {e}")))?;

        let order_id = resp
            .get("orderId")
            .and_then(|v| v.as_i64())
            .context("missing orderId")
            .map_err(|e| DomainError::External(e.to_string()))?
            .to_string();
        Ok(OrderAck {
            order_id,
            symbol: request.symbol,
            side: request.side,
            quantity: request.quantity,
            price: request.price,
            maker_intent: false,
        })
    }

    async fn cancel(&self, order_id: &str) -> DomainResult<()> {
        let mut params = BTreeMap::new();
        params.insert("symbol".to_string(), self.symbol.clone());
        params.insert("orderId".to_string(), order_id.to_string());
        let query = self.signed_query(params)?;
        let url = format!("{}/fapi/v1/order?{query}", self.base_url);
        let headers = self.auth_headers()?;
        self.client
            .delete(url)
            .headers(headers)
            .send()
            .await
            .map_err(|e| DomainError::External(format!("cancel request failed: {e}")))?
            .error_for_status()
            .map_err(|e| DomainError::External(format!("cancel status failed: {e}")))?;
        Ok(())
    }

    async fn fetch_position(&self, symbol: &str) -> DomainResult<Option<PositionSnapshot>> {
        let mut params = BTreeMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        let query = self.signed_query(params)?;
        let url = format!("{}/fapi/v2/positionRisk?{query}", self.base_url);
        let headers = self.auth_headers()?;
        let rows = self
            .client
            .get(url)
            .headers(headers)
            .send()
            .await
            .map_err(|e| DomainError::External(format!("positionRisk request failed: {e}")))?
            .error_for_status()
            .map_err(|e| DomainError::External(format!("positionRisk status failed: {e}")))?
            .json::<Vec<PositionRiskRow>>()
            .await
            .map_err(|e| DomainError::External(format!("positionRisk parse failed: {e}")))?;

        let Some(row) = rows.first() else {
            return Ok(None);
        };
        let qty = row
            .position_amt
            .parse::<f64>()
            .map_err(|e| DomainError::External(format!("invalid positionAmt: {e}")))?;
        if qty.abs() < 1e-12 {
            return Ok(None);
        }
        let side = if qty > 0.0 { Side::Long } else { Side::Short };
        let entry = row
            .entry_price
            .parse::<f64>()
            .map_err(|e| DomainError::External(format!("invalid entryPrice: {e}")))?;
        let unrealized = row
            .unrealized_profit
            .parse::<f64>()
            .map_err(|e| DomainError::External(format!("invalid unrealizedProfit: {e}")))?;
        Ok(Some(PositionSnapshot {
            symbol: symbol.to_string(),
            side,
            quantity: qty.abs(),
            average_entry_price: entry,
            unrealized_pnl: unrealized,
        }))
    }

    async fn fetch_account_equity(&self) -> DomainResult<f64> {
        let params = BTreeMap::new();
        let query = self.signed_query(params)?;
        let url = format!("{}/fapi/v2/account?{query}", self.base_url);
        let headers = self.auth_headers()?;
        let row = self
            .client
            .get(url)
            .headers(headers)
            .send()
            .await
            .map_err(|e| DomainError::External(format!("account request failed: {e}")))?
            .error_for_status()
            .map_err(|e| DomainError::External(format!("account status failed: {e}")))?
            .json::<AccountResponse>()
            .await
            .map_err(|e| DomainError::External(format!("account parse failed: {e}")))?;
        row.total_margin_balance
            .parse::<f64>()
            .map_err(|e| DomainError::External(format!("invalid totalMarginBalance: {e}")))
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OpenInterestHistRow {
    sum_open_interest: String,
    timestamp: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PremiumIndexResponse {
    last_funding_rate: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PositionRiskRow {
    entry_price: String,
    position_amt: String,
    unrealized_profit: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AccountResponse {
    total_margin_balance: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FundingRateRow {
    funding_rate: String,
    funding_time: i64,
}

#[derive(Debug, Clone)]
pub struct UserFillEvent {
    pub timestamp: DateTime<Utc>,
    pub symbol: String,
    pub order_id: String,
    pub client_order_id: String,
    pub side: Side,
    pub execution_type: String,
    pub order_status: String,
    pub last_filled_qty: f64,
    pub last_filled_price: f64,
    pub cumulative_filled_qty: f64,
    pub maker: bool,
    pub fee_paid: f64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListenKeyResponse {
    listen_key: String,
}

#[derive(Debug, Deserialize)]
struct WsKlineEvent {
    #[serde(rename = "k")]
    kline: WsKlineData,
}

#[derive(Debug, Deserialize)]
struct WsKlineData {
    #[serde(rename = "t")]
    open_time: i64,
    #[serde(rename = "T")]
    close_time: i64,
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "o")]
    open: String,
    #[serde(rename = "h")]
    high: String,
    #[serde(rename = "l")]
    low: String,
    #[serde(rename = "c")]
    close: String,
    #[serde(rename = "v")]
    volume: String,
    #[serde(rename = "x")]
    closed: bool,
}

#[derive(Debug, Deserialize)]
struct WsBookTickerEvent {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "b")]
    bid_price: String,
    #[serde(rename = "a")]
    ask_price: String,
    #[serde(rename = "E")]
    event_time: Option<i64>,
    #[serde(rename = "T")]
    trade_time: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct WsUserDataEnvelope {
    #[serde(rename = "e")]
    event_type: Option<String>,
    #[serde(rename = "E")]
    event_time: Option<i64>,
    #[serde(rename = "o")]
    order: Option<WsOrderTradeData>,
}

#[derive(Debug, Deserialize)]
struct WsOrderTradeData {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "c")]
    client_order_id: String,
    #[serde(rename = "S")]
    side: String,
    #[serde(rename = "x")]
    execution_type: String,
    #[serde(rename = "X")]
    order_status: String,
    #[serde(rename = "i")]
    order_id: i64,
    #[serde(rename = "l")]
    last_filled_qty: String,
    #[serde(rename = "L")]
    last_filled_price: String,
    #[serde(rename = "z")]
    cumulative_filled_qty: String,
    #[serde(rename = "m")]
    maker: bool,
    #[serde(rename = "n")]
    fee_paid: String,
    #[serde(rename = "T")]
    trade_time: Option<i64>,
}

fn parse_kline_message(message: &str) -> Option<Kline> {
    let event = serde_json::from_str::<WsKlineEvent>(message).ok()?;
    if !event.kline.closed {
        return None;
    }
    let open_time = DateTime::<Utc>::from_timestamp_millis(event.kline.open_time)?;
    let close_time = DateTime::<Utc>::from_timestamp_millis(event.kline.close_time)?;
    Some(Kline {
        symbol: event.kline.symbol,
        open_time,
        close_time,
        open: event.kline.open.parse::<f64>().ok()?,
        high: event.kline.high.parse::<f64>().ok()?,
        low: event.kline.low.parse::<f64>().ok()?,
        close: event.kline.close.parse::<f64>().ok()?,
        volume: event.kline.volume.parse::<f64>().ok()?,
    })
}

fn parse_book_ticker_message(message: &str) -> Option<BookTicker> {
    let event = serde_json::from_str::<WsBookTickerEvent>(message).ok()?;
    let ts_ms = event
        .event_time
        .or(event.trade_time)
        .unwrap_or_else(|| Utc::now().timestamp_millis());
    let timestamp = DateTime::<Utc>::from_timestamp_millis(ts_ms)?;
    Some(BookTicker {
        symbol: event.symbol,
        bid_price: event.bid_price.parse::<f64>().ok()?,
        ask_price: event.ask_price.parse::<f64>().ok()?,
        timestamp,
    })
}

fn parse_user_fill_message(message: &str) -> Option<UserFillEvent> {
    let event = serde_json::from_str::<WsUserDataEnvelope>(message).ok()?;
    if event.event_type.as_deref() != Some("ORDER_TRADE_UPDATE") {
        return None;
    }
    let order = event.order?;
    let timestamp_ms = order.trade_time.or(event.event_time)?;
    let timestamp = DateTime::<Utc>::from_timestamp_millis(timestamp_ms)?;
    let side = match order.side.as_str() {
        "BUY" => Side::Long,
        "SELL" => Side::Short,
        _ => return None,
    };
    Some(UserFillEvent {
        timestamp,
        symbol: order.symbol,
        order_id: order.order_id.to_string(),
        client_order_id: order.client_order_id,
        side,
        execution_type: order.execution_type,
        order_status: order.order_status,
        last_filled_qty: order.last_filled_qty.parse::<f64>().ok()?,
        last_filled_price: order.last_filled_price.parse::<f64>().ok()?,
        cumulative_filled_qty: order.cumulative_filled_qty.parse::<f64>().ok()?,
        maker: order.maker,
        fee_paid: order.fee_paid.parse::<f64>().ok().unwrap_or(0.0),
    })
}

fn value_as_f64(value: Option<&serde_json::Value>) -> Option<f64> {
    match value {
        Some(v) => {
            if let Some(x) = v.as_f64() {
                Some(x)
            } else if let Some(x) = v.as_i64() {
                Some(x as f64)
            } else {
                v.as_str().and_then(|s| s.parse::<f64>().ok())
            }
        }
        None => None,
    }
}

fn value_as_u32(value: Option<&serde_json::Value>) -> Option<u32> {
    match value {
        Some(v) => {
            if let Some(x) = v.as_u64() {
                u32::try_from(x).ok()
            } else if let Some(x) = v.as_i64() {
                u32::try_from(x).ok()
            } else {
                v.as_str().and_then(|s| s.parse::<u32>().ok())
            }
        }
        None => None,
    }
}

fn value_as_bool(value: Option<&serde_json::Value>) -> Option<bool> {
    match value {
        Some(v) => {
            if let Some(x) = v.as_bool() {
                Some(x)
            } else if let Some(x) = v.as_str() {
                match x {
                    "true" | "TRUE" | "True" => Some(true),
                    "false" | "FALSE" | "False" => Some(false),
                    _ => None,
                }
            } else {
                None
            }
        }
        None => None,
    }
}
