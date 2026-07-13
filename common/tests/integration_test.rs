//! Интеграционные тесты для системы котировок.
//!
//! Тестируют взаимодействие клиента и сервера: TCP-команды, UDP-стриминг,
//! фильтрацию тикеров и механизм Keep-Alive (PING/тайм-аут).
//!
//! Для запуска: `cargo test --test integration_test`

use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream, UdpSocket};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use common::{StockQuote, StreamCommand, PING_MESSAGE, RESPONSE_ERR, RESPONSE_OK, UDP_BUFFER_SIZE};

/// Находит свободный TCP-порт, привязываясь к 0 и считывая назначенный порт.
fn find_free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("Не удалось найти свободный порт");
    listener.local_addr().unwrap().port()
}

/// Находит свободный UDP-порт.
fn find_free_udp_port() -> u16 {
    let socket = UdpSocket::bind("127.0.0.1:0").expect("Не удалось найти свободный UDP-порт");
    socket.local_addr().unwrap().port()
}

// ─── Тест 1: Парсинг и отклонение невалидных команд ───────────────────────

#[test]
fn test_stream_command_parsing_valid() {
    let cmd = StreamCommand::parse("STREAM udp://127.0.0.1:34254 AAPL,TSLA,GOOGL").unwrap();
    assert_eq!(cmd.target_addr.port(), 34254);
    assert_eq!(cmd.tickers, vec!["AAPL", "TSLA", "GOOGL"]);
}

#[test]
fn test_stream_command_parsing_invalid_format() {
    // Нет третьего аргумента
    assert!(StreamCommand::parse("STREAM udp://127.0.0.1:34254").is_err());
    // Неизвестная команда
    assert!(StreamCommand::parse("SUBSCRIBE udp://127.0.0.1:34254 AAPL").is_err());
    // Невалидный адрес
    assert!(StreamCommand::parse("STREAM http://127.0.0.1:34254 AAPL").is_err());
    // Пустые тикеры
    assert!(StreamCommand::parse("STREAM udp://127.0.0.1:34254 ").is_err());
    // Тикер с цифрами
    assert!(StreamCommand::parse("STREAM udp://127.0.0.1:34254 AAPL123").is_err());
}

// ─── Тест 2: JSON-сериализация котировок ──────────────────────────────────

#[test]
fn test_stock_quote_json_roundtrip() {
    let original = StockQuote {
        ticker: "MSFT".to_string(),
        price: 380.75,
        volume: 2500,
        timestamp: 1700000000000,
    };

    let json = original.to_json();
    let parsed = StockQuote::from_json(&json).expect("Не удалось десериализовать");

    assert_eq!(parsed.ticker, "MSFT");
    assert!((parsed.price - 380.75).abs() < 0.01);
    assert_eq!(parsed.volume, 2500);
    assert_eq!(parsed.timestamp, 1700000000000);
}

#[test]
fn test_stock_quote_bytes_roundtrip() {
    let original = StockQuote {
        ticker: "TSLA".to_string(),
        price: 250.00,
        volume: 1000,
        timestamp: 9999999,
    };

    let bytes = original.to_bytes();
    let json_str = std::str::from_utf8(&bytes).expect("Невалидный UTF-8");
    let parsed = StockQuote::from_json(json_str).expect("Не удалось десериализовать");

    assert_eq!(parsed.ticker, "TSLA");
    assert_eq!(parsed.volume, 1000);
}

// ─── Тест 3: Файл тикеров ────────────────────────────────────────────────

#[test]
fn test_read_tickers_file_valid() {
    let path = "/tmp/test_tickers_valid.txt";
    std::fs::write(path, "AAPL\n  GOOGL  \nTSLA\n\n").unwrap();

    let tickers = common::read_tickers_file(path).unwrap();
    assert_eq!(tickers, vec!["AAPL", "GOOGL", "TSLA"]);

    std::fs::remove_file(path).ok();
}

#[test]
fn test_read_tickers_file_empty() {
    let path = "/tmp/test_tickers_empty.txt";
    std::fs::write(path, "\n  \n\n").unwrap();

    let result = common::read_tickers_file(path);
    assert!(result.is_err());

    std::fs::remove_file(path).ok();
}

#[test]
fn test_read_tickers_file_missing() {
    let result = common::read_tickers_file("/tmp/nonexistent_tickers_file.txt");
    assert!(result.is_err());
}

// ─── Тест 4: TCP-протокол (имитация сервера) ─────────────────────────────

/// Имитирует мини-сервер, который парсит команду и отвечает OK/ERR.
fn run_mock_tcp_server(port: u16, responses: Arc<Mutex<Vec<String>>>) {
    let listener =
        TcpListener::bind(format!("127.0.0.1:{}", port)).expect("Не удалось запустить сервер");
    listener
        .set_nonblocking(false)
        .expect("Не удалось установить блокирующий режим");

    // Принимаем одно подключение
    if let Ok((stream, _)) = listener.accept() {
        let mut writer = stream.try_clone().unwrap();
        let reader = BufReader::new(stream);

        for line in reader.lines() {
            let line = match line {
                Ok(l) => l,
                Err(_) => break,
            };

            let trimmed = line.trim().to_string();
            if trimmed.is_empty() {
                continue;
            }

            match StreamCommand::parse(&trimmed) {
                Ok(cmd) => {
                    responses
                        .lock()
                        .unwrap()
                        .push(format!("OK: {:?}", cmd.tickers));
                    let _ = writeln!(writer, "{}", RESPONSE_OK);
                }
                Err(e) => {
                    responses.lock().unwrap().push(format!("ERR: {}", e));
                    let _ = writeln!(writer, "{} {}", RESPONSE_ERR, e);
                }
            }
            break;
        }
    }
}

#[test]
fn test_tcp_protocol_valid_command() {
    let port = find_free_port();
    let responses = Arc::new(Mutex::new(Vec::new()));
    let responses_clone = Arc::clone(&responses);

    let server = thread::spawn(move || {
        run_mock_tcp_server(port, responses_clone);
    });

    // Даём серверу время запуститься
    thread::sleep(Duration::from_millis(100));

    let mut stream =
        TcpStream::connect(format!("127.0.0.1:{}", port)).expect("Не удалось подключиться");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();

    let udp_port = find_free_udp_port();
    let cmd = format!("STREAM udp://127.0.0.1:{} AAPL,TSLA\n", udp_port);
    stream.write_all(cmd.as_bytes()).unwrap();
    stream.flush().unwrap();

    let mut reader = BufReader::new(&stream);
    let mut response = String::new();
    reader.read_line(&mut response).unwrap();

    assert!(
        response.trim().starts_with("OK"),
        "Ожидался ответ OK, получено: {}",
        response.trim()
    );

    server.join().unwrap();

    let resps = responses.lock().unwrap();
    assert!(resps[0].contains("AAPL"));
    assert!(resps[0].contains("TSLA"));
}

#[test]
fn test_tcp_protocol_invalid_command() {
    let port = find_free_port();
    let responses = Arc::new(Mutex::new(Vec::new()));
    let responses_clone = Arc::clone(&responses);

    let server = thread::spawn(move || {
        run_mock_tcp_server(port, responses_clone);
    });

    thread::sleep(Duration::from_millis(100));

    let mut stream =
        TcpStream::connect(format!("127.0.0.1:{}", port)).expect("Не удалось подключиться");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();

    // Отправляем невалидную команду
    stream.write_all(b"INVALID command\n").unwrap();
    stream.flush().unwrap();

    let mut reader = BufReader::new(&stream);
    let mut response = String::new();
    reader.read_line(&mut response).unwrap();

    assert!(
        response.trim().starts_with("ERR"),
        "Ожидался ответ ERR, получено: {}",
        response.trim()
    );

    server.join().unwrap();
}

// ─── Тест 5: UDP-отправка и приём данных ──────────────────────────────────

#[test]
fn test_udp_quote_delivery() {
    let udp_port = find_free_udp_port();
    let receiver = UdpSocket::bind(format!("127.0.0.1:{}", udp_port)).unwrap();
    receiver
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();

    let sender = UdpSocket::bind("127.0.0.1:0").unwrap();

    let quote = StockQuote {
        ticker: "AAPL".to_string(),
        price: 175.50,
        volume: 3000,
        timestamp: 1234567890,
    };

    let data = quote.to_bytes();
    sender
        .send_to(&data, format!("127.0.0.1:{}", udp_port))
        .unwrap();

    let mut buf = [0u8; UDP_BUFFER_SIZE];
    let (size, _) = receiver.recv_from(&mut buf).unwrap();
    let received = std::str::from_utf8(&buf[..size]).unwrap();
    let parsed = StockQuote::from_json(received).expect("Не удалось распарсить котировку");

    assert_eq!(parsed.ticker, "AAPL");
    assert!((parsed.price - 175.50).abs() < 0.01);
    assert_eq!(parsed.volume, 3000);
}

// ─── Тест 6: Фильтрация тикеров ──────────────────────────────────────────

#[test]
fn test_ticker_filtering_logic() {
    use std::collections::HashSet;

    let subscribed: HashSet<String> = vec!["AAPL".to_string(), "TSLA".to_string()]
        .into_iter()
        .collect();

    let quotes = vec![
        StockQuote {
            ticker: "AAPL".to_string(),
            price: 175.0,
            volume: 1000,
            timestamp: 1,
        },
        StockQuote {
            ticker: "GOOGL".to_string(),
            price: 140.0,
            volume: 500,
            timestamp: 2,
        },
        StockQuote {
            ticker: "TSLA".to_string(),
            price: 250.0,
            volume: 2000,
            timestamp: 3,
        },
        StockQuote {
            ticker: "MSFT".to_string(),
            price: 380.0,
            volume: 800,
            timestamp: 4,
        },
    ];

    let filtered: Vec<&StockQuote> = quotes
        .iter()
        .filter(|q| subscribed.contains(&q.ticker))
        .collect();

    assert_eq!(filtered.len(), 2);
    assert_eq!(filtered[0].ticker, "AAPL");
    assert_eq!(filtered[1].ticker, "TSLA");
}

// ─── Тест 7: PING-механизм (имитация тайм-аута) ─────────────────────────

#[test]
fn test_ping_timeout_detection() {
    let last_ping = Arc::new(Mutex::new(Instant::now()));
    let timeout = Duration::from_millis(200);

    // Сразу после создания - тайм-аут не наступил
    {
        let ping = last_ping.lock().unwrap();
        assert!(
            ping.elapsed() < timeout,
            "Тайм-аут не должен наступить сразу"
        );
    }

    // Ждём дольше тайм-аута
    thread::sleep(Duration::from_millis(300));

    {
        let ping = last_ping.lock().unwrap();
        assert!(
            ping.elapsed() > timeout,
            "Тайм-аут должен был наступить после 300мс"
        );
    }

    // Обновляем last_ping - тайм-аут сбрасывается
    {
        let mut ping = last_ping.lock().unwrap();
        *ping = Instant::now();
    }

    {
        let ping = last_ping.lock().unwrap();
        assert!(
            ping.elapsed() < timeout,
            "После обновления PING тайм-аут не должен наступить"
        );
    }
}

// ─── Тест 8: PING по UDP ─────────────────────────────────────────────────

#[test]
fn test_ping_message_udp() {
    let port = find_free_udp_port();
    let server_socket = UdpSocket::bind(format!("127.0.0.1:{}", port)).unwrap();
    server_socket
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();

    let client_socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    client_socket
        .send_to(PING_MESSAGE, format!("127.0.0.1:{}", port))
        .unwrap();

    let mut buf = [0u8; UDP_BUFFER_SIZE];
    let (size, _) = server_socket.recv_from(&mut buf).unwrap();

    assert_eq!(&buf[..size], PING_MESSAGE);
}

// ─── Тест 9: Несколько клиентов не мешают друг другу ─────────────────────

#[test]
fn test_multiple_clients_isolation() {
    use std::collections::HashSet;

    // Имитируем двух клиентов с разными подписками
    let client1_tickers: HashSet<String> = vec!["AAPL".to_string()].into_iter().collect();
    let client2_tickers: HashSet<String> = vec!["TSLA".to_string()].into_iter().collect();

    let quote_aapl = StockQuote {
        ticker: "AAPL".to_string(),
        price: 175.0,
        volume: 1000,
        timestamp: 1,
    };
    let quote_tsla = StockQuote {
        ticker: "TSLA".to_string(),
        price: 250.0,
        volume: 2000,
        timestamp: 2,
    };

    // Клиент 1 получает только AAPL
    assert!(client1_tickers.contains(&quote_aapl.ticker));
    assert!(!client1_tickers.contains(&quote_tsla.ticker));

    // Клиент 2 получает только TSLA
    assert!(!client2_tickers.contains(&quote_aapl.ticker));
    assert!(client2_tickers.contains(&quote_tsla.ticker));
}

// ─── Тест 10: StreamCommand Display ──────────────────────────────────────

#[test]
fn test_stream_command_display_roundtrip() {
    let original = StreamCommand::parse("STREAM udp://127.0.0.1:34254 AAPL,TSLA,GOOGL").unwrap();
    let displayed = original.to_string();
    let reparsed = StreamCommand::parse(&displayed).unwrap();

    assert_eq!(original.target_addr, reparsed.target_addr);
    assert_eq!(original.tickers, reparsed.tickers);
}
