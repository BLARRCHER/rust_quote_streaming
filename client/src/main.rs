//! Quote Client — клиент для получения биржевых котировок.
//!
//! Подключается к серверу по TCP, отправляет команду STREAM,
//! получает котировки по UDP и поддерживает соединение через PING.

use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpStream, UdpSocket};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use clap::Parser;
use log::{error, info, warn};

use common::{
    read_tickers_file, StockQuote, StreamCommand, PING_INTERVAL_SECS, PING_MESSAGE,
    RESPONSE_OK, UDP_BUFFER_SIZE,
};

/// Клиент для получения биржевых котировок в реальном времени.
#[derive(Parser, Debug)]
#[command(name = "quote_client")]
#[command(about = "Клиент котировок — подключается к серверу и получает данные по UDP")]
struct Args {
    /// Адрес TCP-сервера (например, 127.0.0.1:7878).
    #[arg(long, default_value = "127.0.0.1:7878")]
    server_addr: String,

    /// Локальный порт для приёма UDP-данных.
    #[arg(long, default_value_t = 34254)]
    udp_port: u16,

    /// Путь к файлу со списком тикеров для подписки.
    #[arg(long, default_value = "tickers.txt")]
    tickers_file: String,
}

fn main() {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let args = Args::parse();

    // Флаг для корректного завершения по Ctrl+C
    let running = Arc::new(AtomicBool::new(true));
    let running_ctrlc = Arc::clone(&running);

    if let Err(e) = ctrlc::set_handler(move || {
        info!("Получен сигнал завершения (Ctrl+C)");
        running_ctrlc.store(false, Ordering::Relaxed);
    }) {
        error!("Не удалось установить обработчик Ctrl+C: {}", e);
        std::process::exit(1);
    }

    // Читаем файл тикеров
    let tickers = match read_tickers_file(&args.tickers_file) {
        Ok(t) => {
            info!("Загружено {} тикеров из '{}'", t.len(), args.tickers_file);
            t
        }
        Err(e) => {
            error!("{}", e);
            std::process::exit(1);
        }
    };

    // Формируем адрес для приёма UDP-данных
    let udp_local_addr = format!("0.0.0.0:{}", args.udp_port);
    let udp_target_for_server = format!("127.0.0.1:{}", args.udp_port);

    // Создаём UDP-сокет заранее, чтобы убедиться, что порт доступен
    let udp_socket = match UdpSocket::bind(&udp_local_addr) {
        Ok(s) => {
            info!("UDP-сокет привязан к {}", udp_local_addr);
            s
        }
        Err(e) => {
            error!("Не удалось привязать UDP-сокет к {}: {}", udp_local_addr, e);
            std::process::exit(1);
        }
    };

    // Подключаемся к TCP-серверу и отправляем команду STREAM
    if let Err(e) = send_stream_command(&args.server_addr, &udp_target_for_server, &tickers) {
        error!("Не удалось отправить команду серверу: {}", e);
        std::process::exit(1);
    }

    info!(
        "Стрим запущен. Ожидаем котировки на порту {}...",
        args.udp_port
    );

    // Устанавливаем тайм-аут для UDP-сокета, чтобы периодически проверять флаг остановки
    if let Err(e) = udp_socket.set_read_timeout(Some(Duration::from_secs(1))) {
        error!("Не удалось установить тайм-аут чтения UDP: {}", e);
        std::process::exit(1);
    }

    // Адрес UDP-отправителя сервера (определяется при получении первого пакета).
    // PING-сообщения отправляются на этот адрес.
    let server_udp_addr: Arc<Mutex<Option<SocketAddr>>> = Arc::new(Mutex::new(None));

    // Клонируем сокет для потока PING (через try_clone)
    let ping_socket = match udp_socket.try_clone() {
        Ok(s) => s,
        Err(e) => {
            error!("Не удалось клонировать UDP-сокет для PING: {}", e);
            std::process::exit(1);
        }
    };

    // Запускаем поток для отправки PING
    let ping_running = Arc::clone(&running);
    let ping_addr = Arc::clone(&server_udp_addr);

    let ping_handle = thread::Builder::new()
        .name("ping-sender".to_string())
        .spawn(move || {
            run_ping_sender(ping_socket, ping_addr, ping_running);
        })
        .expect("Не удалось запустить поток PING");

    // Основной цикл: получаем и выводим котировки
    let mut buf = [0u8; UDP_BUFFER_SIZE];
    let mut received_count: u64 = 0;

    while running.load(Ordering::Relaxed) {
        match udp_socket.recv_from(&mut buf) {
            Ok((size, src_addr)) => {
                // Запоминаем адрес отправителя при первом пакете
                {
                    let mut addr_guard =
                        server_udp_addr.lock().unwrap_or_else(|e| e.into_inner());
                    if addr_guard.is_none() {
                        info!(
                            "Обнаружен адрес UDP-отправителя сервера: {}",
                            src_addr
                        );
                        *addr_guard = Some(src_addr);
                    }
                }

                let data = match std::str::from_utf8(&buf[..size]) {
                    Ok(s) => s,
                    Err(e) => {
                        warn!("Получены невалидные UTF-8 данные: {}", e);
                        continue;
                    }
                };

                match StockQuote::from_json(data) {
                    Some(quote) => {
                        received_count += 1;
                        info!(
                            "[#{:>6}] {} | ${:.2} | vol: {} | ts: {}",
                            received_count,
                            quote.ticker,
                            quote.price,
                            quote.volume,
                            quote.timestamp
                        );
                    }
                    None => {
                        warn!("Не удалось распарсить котировку: {}", data);
                    }
                }
            }
            Err(ref e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut =>
            {
                // Тайм-аут — проверяем флаг остановки и продолжаем
                continue;
            }
            Err(e) => {
                warn!("Ошибка приёма UDP: {}", e);
            }
        }
    }

    info!("Завершение работы клиента...");
    info!("Всего получено котировок: {}", received_count);

    // Ждём завершения потока PING
    let _ = ping_handle.join();

    info!("Клиент остановлен.");
}

/// Подключается к TCP-серверу и отправляет команду STREAM.
fn send_stream_command(
    server_addr: &str,
    udp_target: &str,
    tickers: &[String],
) -> Result<(), String> {
    info!("Подключение к серверу {}...", server_addr);

    let mut stream = TcpStream::connect(server_addr)
        .map_err(|e| format!("Не удалось подключиться к {}: {}", server_addr, e))?;

    // Устанавливаем тайм-аут чтения ответа
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .map_err(|e| format!("Не удалось установить тайм-аут TCP: {}", e))?;

    // Формируем и отправляем команду
    let cmd = StreamCommand {
        target_addr: udp_target
            .parse()
            .map_err(|e| format!("Невалидный UDP-адрес '{}': {}", udp_target, e))?,
        tickers: tickers.to_vec(),
    };

    let cmd_str = cmd.to_string();
    info!("Отправка команды: {}", cmd_str);

    writeln!(stream, "{}", cmd_str)
        .map_err(|e| format!("Не удалось отправить команду: {}", e))?;
    stream
        .flush()
        .map_err(|e| format!("Не удалось отправить данные: {}", e))?;

    // Читаем ответ сервера
    let mut reader = BufReader::new(&stream);
    let mut response = String::new();
    reader
        .read_line(&mut response)
        .map_err(|e| format!("Не удалось прочитать ответ: {}", e))?;

    let response = response.trim().to_string();
    info!("Ответ сервера: {}", response);

    if !response.starts_with(RESPONSE_OK) {
        return Err(format!("Сервер вернул ошибку: {}", response));
    }

    Ok(())
}

/// Поток отправки PING-сообщений серверу.
///
/// Использует клонированный UDP-сокет для отправки PING на адрес
/// UDP-отправителя сервера. Адрес определяется основным потоком
/// при получении первого пакета данных.
fn run_ping_sender(
    socket: UdpSocket,
    server_addr: Arc<Mutex<Option<SocketAddr>>>,
    running: Arc<AtomicBool>,
) {
    let interval = Duration::from_secs(PING_INTERVAL_SECS);
    let sleep_step = Duration::from_millis(100);

    info!(
        "Поток PING запущен (интервал: {} сек.)",
        PING_INTERVAL_SECS
    );

    while running.load(Ordering::Relaxed) {
        // Спим интервал PING, проверяя флаг остановки каждые 100мс
        let mut elapsed = Duration::ZERO;
        while elapsed < interval && running.load(Ordering::Relaxed) {
            thread::sleep(sleep_step);
            elapsed += sleep_step;
        }

        if !running.load(Ordering::Relaxed) {
            break;
        }

        // Получаем адрес сервера (может быть ещё не определён)
        let addr = {
            let guard = server_addr.lock().unwrap_or_else(|e| e.into_inner());
            *guard
        };

        match addr {
            Some(target) => {
                match socket.send_to(PING_MESSAGE, target) {
                    Ok(_) => {
                        info!("PING отправлен на {}", target);
                    }
                    Err(e) => {
                        warn!("Ошибка отправки PING на {}: {}", target, e);
                    }
                }
            }
            None => {
                // Адрес ещё не определён — ждём первого пакета данных
                info!("PING: ожидание определения адреса сервера...");
            }
        }
    }

    info!("Поток PING остановлен");
}
