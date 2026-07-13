//! Модуль генерации котировок.
//!
//! Реализует генератор искусственных биржевых данных с использованием
//! случайного блуждания для моделирования изменения цен.

use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use rand::Rng;

use common::StockQuote;

/// Начальные цены для известных тикеров (приблизительные значения).
const KNOWN_TICKERS: &[(&str, f64)] = &[
    ("AAPL", 175.0),
    ("MSFT", 380.0),
    ("GOOGL", 140.0),
    ("AMZN", 180.0),
    ("NVDA", 500.0),
    ("META", 360.0),
    ("TSLA", 250.0),
    ("JPM", 170.0),
    ("JNJ", 160.0),
    ("V", 270.0),
    ("PG", 155.0),
    ("UNH", 520.0),
    ("HD", 350.0),
    ("DIS", 100.0),
    ("PYPL", 65.0),
    ("NFLX", 480.0),
    ("ADBE", 550.0),
    ("CRM", 260.0),
    ("INTC", 45.0),
    ("CSCO", 50.0),
    ("PFE", 28.0),
    ("ABT", 110.0),
    ("TMO", 530.0),
    ("ABBV", 170.0),
    ("LLY", 600.0),
    ("PEP", 175.0),
    ("COST", 570.0),
    ("TXN", 170.0),
    ("AVGO", 620.0),
    ("ACN", 340.0),
    ("QCOM", 120.0),
    ("DHR", 240.0),
    ("MDT", 80.0),
    ("NKE", 105.0),
    ("UPS", 150.0),
    ("RTX", 90.0),
    ("HON", 200.0),
    ("ORCL", 120.0),
    ("LIN", 400.0),
    ("AMGN", 280.0),
    ("LOW", 220.0),
    ("SBUX", 95.0),
    ("SPGI", 430.0),
    ("INTU", 620.0),
    ("ISRG", 370.0),
    ("T", 17.0),
    ("BMY", 50.0),
    ("DE", 380.0),
    ("PLD", 130.0),
    ("CI", 290.0),
    ("CAT", 270.0),
    ("GS", 370.0),
    ("UNP", 240.0),
    ("AMT", 210.0),
    ("AXP", 190.0),
    ("MS", 85.0),
    ("BLK", 750.0),
    ("GE", 120.0),
    ("SYK", 320.0),
    ("GILD", 80.0),
    ("MMM", 100.0),
    ("MO", 45.0),
    ("LMT", 450.0),
    ("FISV", 140.0),
    ("ADI", 190.0),
    ("BKNG", 3500.0),
    ("C", 50.0),
    ("SO", 70.0),
    ("NEE", 75.0),
    ("ZTS", 190.0),
    ("TGT", 140.0),
    ("DUK", 100.0),
    ("ICE", 120.0),
    ("BDX", 240.0),
    ("PNC", 150.0),
    ("CMCSA", 42.0),
    ("SCHW", 65.0),
    ("MDLZ", 72.0),
    ("TJX", 95.0),
    ("USB", 40.0),
    ("CL", 80.0),
    ("EMR", 100.0),
    ("APD", 280.0),
    ("COF", 120.0),
    ("FDX", 260.0),
    ("AON", 330.0),
    ("WM", 175.0),
    ("ECL", 190.0),
    ("ITW", 250.0),
    ("VRTX", 380.0),
    ("D", 50.0),
    ("NSC", 240.0),
    ("PGR", 160.0),
    ("ETN", 220.0),
    ("FIS", 60.0),
    ("PSA", 290.0),
    ("KLAC", 580.0),
    ("MCD", 290.0),
    ("ADP", 250.0),
    ("APTV", 85.0),
    ("AEP", 88.0),
    ("MCO", 380.0),
    ("SHW", 320.0),
    ("DD", 75.0),
    ("ROP", 530.0),
    ("SLB", 50.0),
    ("HUM", 370.0),
    ("BSX", 60.0),
    ("NOC", 470.0),
    ("EW", 75.0),
];

/// Максимальное изменение цены за одну итерацию (в процентах от текущей цены).
const MAX_PRICE_CHANGE_PERCENT: f64 = 0.5;

/// Минимально допустимая цена акции.
const MIN_PRICE: f64 = 0.01;

/// Генератор котировок с поддержкой случайного блуждания.
pub struct QuoteGenerator {
    /// Текущие цены для каждого тикера.
    prices: HashMap<String, f64>,
    /// Упорядоченный список тикеров для детерминированного обхода.
    tickers: Vec<String>,
}

impl QuoteGenerator {
    /// Создаёт новый генератор со всеми известными тикерами.
    pub fn new() -> Self {
        let mut prices = HashMap::new();
        let mut tickers = Vec::new();

        for &(ticker, initial_price) in KNOWN_TICKERS {
            prices.insert(ticker.to_string(), initial_price);
            tickers.push(ticker.to_string());
        }

        QuoteGenerator { prices, tickers }
    }

    /// Возвращает количество тикеров в генераторе.
    pub fn ticker_count(&self) -> usize {
        self.tickers.len()
    }

    /// Генерирует котировку для одного тикера с использованием случайного блуждания.
    ///
    /// Цена изменяется на случайную величину в пределах ±MAX_PRICE_CHANGE_PERCENT
    /// от текущего значения.
    pub fn generate_quote(&mut self, ticker: &str) -> Option<StockQuote> {
        let last_price = self.prices.get_mut(ticker)?;
        let mut rng = rand::thread_rng();

        // Случайное блуждание: цена меняется на ±MAX_PRICE_CHANGE_PERCENT%
        let change_percent = rng.gen_range(
            -MAX_PRICE_CHANGE_PERCENT..MAX_PRICE_CHANGE_PERCENT,
        );
        let price_change = *last_price * change_percent / 100.0;
        *last_price = (*last_price + price_change).max(MIN_PRICE);

        // Объём зависит от популярности тикера
        let volume = match ticker {
            "AAPL" | "MSFT" | "TSLA" | "GOOGL" | "AMZN" | "NVDA" | "META" => {
                1000 + (rng.gen::<f64>() * 5000.0) as u32
            }
            _ => 100 + (rng.gen::<f64>() * 1000.0) as u32,
        };

        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("Системное время раньше UNIX epoch")
            .as_millis() as u64;

        Some(StockQuote {
            ticker: ticker.to_string(),
            price: *last_price,
            volume,
            timestamp,
        })
    }

    /// Генерирует котировки для всех тикеров.
    pub fn generate_all(&mut self) -> Vec<StockQuote> {
        let tickers = self.tickers.clone();
        let mut quotes = Vec::with_capacity(tickers.len());

        for ticker in &tickers {
            if let Some(quote) = self.generate_quote(ticker) {
                quotes.push(quote);
            }
        }

        quotes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_generator_creates_quotes() {
        let mut gen = QuoteGenerator::new();
        let quote = gen.generate_quote("AAPL").unwrap();
        assert_eq!(quote.ticker, "AAPL");
        assert!(quote.price > 0.0);
        assert!(quote.volume > 0);
        assert!(quote.timestamp > 0);
    }

    #[test]
    fn test_generator_unknown_ticker_returns_none() {
        let mut gen = QuoteGenerator::new();
        assert!(gen.generate_quote("UNKNOWN").is_none());
    }

    #[test]
    fn test_generate_all_returns_all_tickers() {
        let mut gen = QuoteGenerator::new();
        let quotes = gen.generate_all();
        assert_eq!(quotes.len(), KNOWN_TICKERS.len());
    }

    #[test]
    fn test_price_changes_with_random_walk() {
        let mut gen = QuoteGenerator::new();
        let initial = gen.generate_quote("AAPL").unwrap().price;
        // Генерируем много котировок - цена должна измениться
        for _ in 0..100 {
            gen.generate_quote("AAPL");
        }
        let final_price = gen.generate_quote("AAPL").unwrap().price;
        // Цена не должна остаться точно такой же после 100 итераций
        // (вероятность крайне мала)
        assert!(
            (initial - final_price).abs() > f64::EPSILON,
            "Цена не изменилась после 100 итераций"
        );
    }
}
