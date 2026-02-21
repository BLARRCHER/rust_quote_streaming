//! Общая библиотека для сервера и клиента котировок.
//!
//! Содержит структуры данных, протокол команд и константы,
//! используемые обоими приложениями.

use std::fmt;
use std::net::SocketAddr;

// ─── Константы протокола ───────────────────────────────────────────────────

/// Интервал отправки PING-сообщений клиентом (в секундах).
pub const PING_INTERVAL_SECS: u64 = 2;

/// Тайм-аут ожидания PING от клиента (в секундах).
/// Если сервер не получает PING в течение этого времени, стриминг прекращается.
pub const PING_TIMEOUT_SECS: u64 = 5;

/// Порт TCP-сервера по умолчанию.
pub const DEFAULT_SERVER_PORT: u16 = 7878;

/// Интервал генерации котировок (в миллисекундах).
pub const QUOTE_GENERATION_INTERVAL_MS: u64 = 100;

/// Максимальный размер UDP-пакета.
pub const UDP_BUFFER_SIZE: usize = 4096;

/// Сообщение PING, отправляемое клиентом.
pub const PING_MESSAGE: &[u8] = b"PING";

/// Префикс ответа сервера при успешной обработке команды.
pub const RESPONSE_OK: &str = "OK";

/// Префикс ответа сервера при ошибке.
pub const RESPONSE_ERR: &str = "ERR";

/// Максимально допустимая длина тикера.
const MAX_TICKER_LEN: usize = 10;

/// Максимально допустимое количество тикеров в одной команде.
const MAX_TICKERS_PER_COMMAND: usize = 200;

// ─── Структура котировки ───────────────────────────────────────────────────

/// Котировка акции — основная единица данных, передаваемая по UDP.
#[derive(Debug, Clone)]
pub struct StockQuote {
    /// Биржевой тикер (например, "AAPL").
    pub ticker: String,
    /// Текущая цена акции.
    pub price: f64,
    /// Объём торгов (количество акций в сделке).
    pub volume: u32,
    /// Временная метка в миллисекундах от UNIX epoch.
    pub timestamp: u64,
}

impl StockQuote {
    /// Сериализует котировку в JSON-строку для передачи по UDP.
    ///
    /// Формат: `{"ticker":"AAPL","price":150.25,"volume":1234,"timestamp":1234567890}`
    pub fn to_json(&self) -> String {
        format!(
            r#"{{"ticker":"{}","price":{:.2},"volume":{},"timestamp":{}}}"#,
            self.ticker, self.price, self.volume, self.timestamp
        )
    }

    /// Десериализует котировку из JSON-строки.
    ///
    /// Выполняет ручной парсинг для избежания зависимости от serde.
    pub fn from_json(s: &str) -> Option<Self> {
        let ticker = extract_json_string(s, "ticker")?;

        // Валидация: тикер не должен быть пустым или слишком длинным
        if ticker.is_empty() || ticker.len() > MAX_TICKER_LEN {
            return None;
        }

        let price = extract_json_number::<f64>(s, "price")?;
        if !price.is_finite() || price < 0.0 {
            return None;
        }

        let volume = extract_json_number::<u32>(s, "volume")?;
        let timestamp = extract_json_number::<u64>(s, "timestamp")?;

        Some(StockQuote {
            ticker,
            price,
            volume,
            timestamp,
        })
    }

    /// Сериализует котировку в байты (UTF-8 JSON).
    pub fn to_bytes(&self) -> Vec<u8> {
        self.to_json().into_bytes()
    }
}

impl fmt::Display for StockQuote {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "[{}] {} — ${:.2}, vol: {}, ts: {}",
            self.timestamp, self.ticker, self.price, self.volume, self.timestamp
        )
    }
}

// ─── Протокол команд ──────────────────────────────────────────────────────

/// Команда STREAM, отправляемая клиентом серверу по TCP.
///
/// Формат: `STREAM udp://<ip>:<port> <TICKER1>,<TICKER2>,...`
#[derive(Debug, Clone)]
pub struct StreamCommand {
    /// Адрес, на который сервер будет отправлять UDP-данные.
    pub target_addr: SocketAddr,
    /// Список тикеров для подписки.
    pub tickers: Vec<String>,
}

impl StreamCommand {
    /// Парсит строку команды в структуру `StreamCommand`.
    ///
    /// Ожидаемый формат: `STREAM udp://<ip>:<port> <TICKER1>,<TICKER2>,...`
    pub fn parse(input: &str) -> Result<Self, String> {
        let input = input.trim();
        let parts: Vec<&str> = input.splitn(3, ' ').collect();

        if parts.len() != 3 {
            return Err(format!(
                "Неверный формат команды. Ожидается: STREAM udp://<ip>:<port> <tickers>. Получено: '{}'",
                input
            ));
        }

        // Проверяем команду
        if parts[0].to_uppercase() != "STREAM" {
            return Err(format!(
                "Неизвестная команда: '{}'. Поддерживается: STREAM",
                parts[0]
            ));
        }

        // Парсим UDP-адрес
        let udp_part = parts[1];
        let addr_str = udp_part.strip_prefix("udp://").ok_or_else(|| {
            format!(
                "Неверный формат адреса: '{}'. Ожидается: udp://<ip>:<port>",
                udp_part
            )
        })?;

        let target_addr: SocketAddr = addr_str
            .parse()
            .map_err(|e| format!("Не удалось распарсить адрес '{}': {}", addr_str, e))?;

        // Парсим и валидируем список тикеров
        let tickers: Vec<String> = parts[2]
            .split(',')
            .map(|t| t.trim().to_uppercase())
            .filter(|t| !t.is_empty())
            .collect();

        if tickers.is_empty() {
            return Err("Список тикеров пуст".to_string());
        }

        if tickers.len() > MAX_TICKERS_PER_COMMAND {
            return Err(format!(
                "Слишком много тикеров: {} (максимум {})",
                tickers.len(),
                MAX_TICKERS_PER_COMMAND
            ));
        }

        // Валидируем каждый тикер: только латинские буквы, не длиннее MAX_TICKER_LEN
        for ticker in &tickers {
            if ticker.len() > MAX_TICKER_LEN {
                return Err(format!(
                    "Тикер '{}' слишком длинный (максимум {} символов)",
                    ticker, MAX_TICKER_LEN
                ));
            }
            if !ticker.chars().all(|c| c.is_ascii_alphabetic()) {
                return Err(format!(
                    "Тикер '{}' содержит недопустимые символы (разрешены только латинские буквы)",
                    ticker
                ));
            }
        }

        Ok(StreamCommand {
            target_addr,
            tickers,
        })
    }
}

impl fmt::Display for StreamCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "STREAM udp://{} {}",
            self.target_addr,
            self.tickers.join(",")
        )
    }
}

// ─── Вспомогательные функции для парсинга JSON ────────────────────────────

/// Извлекает строковое значение из JSON по ключу.
fn extract_json_string(json: &str, key: &str) -> Option<String> {
    let pattern = format!(r#""{}":""#, key);
    let start = json.find(&pattern)? + pattern.len();
    let rest = &json[start..];
    let end = rest.find('"')?;
    Some(rest[..end].to_string())
}

/// Извлекает числовое значение из JSON по ключу.
fn extract_json_number<T: std::str::FromStr>(json: &str, key: &str) -> Option<T> {
    let pattern = format!(r#""{}":"#, key);
    let start = json.find(&pattern)? + pattern.len();
    let rest = &json[start..];
    // Число заканчивается запятой, закрывающей скобкой или концом строки
    let end = rest
        .find(|c: char| c == ',' || c == '}')
        .unwrap_or(rest.len());
    rest[..end].trim().parse().ok()
}

// ─── Вспомогательные функции ──────────────────────────────────────────────

/// Читает файл тикеров: по одному тикеру на строку, игнорируя пустые строки и пробелы.
pub fn read_tickers_file(path: &str) -> Result<Vec<String>, String> {
    let content = std::fs::read_to_string(path)
        .map_err(|e| format!("Не удалось прочитать файл '{}': {}", path, e))?;

    let tickers: Vec<String> = content
        .lines()
        .map(|line| line.trim().to_uppercase())
        .filter(|line| !line.is_empty())
        .collect();

    if tickers.is_empty() {
        return Err(format!("Файл '{}' не содержит тикеров", path));
    }

    Ok(tickers)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_stock_quote_json_roundtrip() {
        let quote = StockQuote {
            ticker: "AAPL".to_string(),
            price: 150.25,
            volume: 1234,
            timestamp: 1234567890,
        };
        let json = quote.to_json();
        let parsed = StockQuote::from_json(&json).expect("Не удалось распарсить JSON");
        assert_eq!(parsed.ticker, "AAPL");
        assert!((parsed.price - 150.25).abs() < 0.01);
        assert_eq!(parsed.volume, 1234);
        assert_eq!(parsed.timestamp, 1234567890);
    }

    #[test]
    fn test_stock_quote_rejects_invalid_data() {
        // Отрицательная цена
        let json = r#"{"ticker":"AAPL","price":-10.0,"volume":100,"timestamp":123}"#;
        assert!(StockQuote::from_json(json).is_none());

        // Пустой тикер
        let json = r#"{"ticker":"","price":10.0,"volume":100,"timestamp":123}"#;
        assert!(StockQuote::from_json(json).is_none());
    }

    #[test]
    fn test_stream_command_parse() {
        let cmd = StreamCommand::parse("STREAM udp://127.0.0.1:34254 AAPL,TSLA")
            .expect("Не удалось распарсить команду");
        assert_eq!(cmd.target_addr.port(), 34254);
        assert_eq!(cmd.tickers, vec!["AAPL", "TSLA"]);
    }

    #[test]
    fn test_stream_command_invalid() {
        assert!(StreamCommand::parse("INVALID command").is_err());
        assert!(StreamCommand::parse("STREAM badaddr AAPL").is_err());
        assert!(StreamCommand::parse("STREAM udp://127.0.0.1:34254 ").is_err());
    }

    #[test]
    fn test_stream_command_rejects_invalid_tickers() {
        // Тикер с цифрами
        assert!(StreamCommand::parse("STREAM udp://127.0.0.1:34254 AAPL123").is_err());
        // Слишком длинный тикер
        assert!(
            StreamCommand::parse("STREAM udp://127.0.0.1:34254 VERYLONGTICKER").is_err()
        );
    }

    #[test]
    fn test_stream_command_roundtrip() {
        let cmd = StreamCommand::parse("STREAM udp://127.0.0.1:34254 AAPL,TSLA,GOOGL")
            .expect("Не удалось распарсить команду");
        let s = cmd.to_string();
        let cmd2 = StreamCommand::parse(&s).expect("Не удалось распарсить повторно");
        assert_eq!(cmd.tickers, cmd2.tickers);
        assert_eq!(cmd.target_addr, cmd2.target_addr);
    }

    #[test]
    fn test_display_for_stock_quote() {
        let quote = StockQuote {
            ticker: "TSLA".to_string(),
            price: 250.50,
            volume: 3000,
            timestamp: 9999999,
        };
        let display = format!("{}", quote);
        assert!(display.contains("TSLA"));
        assert!(display.contains("250.50"));
        assert!(display.contains("3000"));
    }
}
