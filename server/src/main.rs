//! Quote Server - генератор и стример биржевых котировок.
//!
//! Запускает TCP-сервер, принимает команды STREAM от клиентов,
//! генерирует котировки и рассылает их по UDP.

mod generator;

use std::collections::HashSet;
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use crossbeam_channel::{Receiver, Sender};
use log::{error, info, warn};

use common::{
    StockQuote, StreamCommand, PING_MESSAGE, PING_TIMEOUT_SECS, QUOTE_GENERATION_INTERVAL_MS,
    RESPONSE_ERR, RESPONSE_OK, UDP_BUFFER_SIZE,
};
use generator::QuoteGenerator;

<<<<<<< Updated upstream
/// Адрес TCP-сервера по умолчанию.
const SERVER_ADDR: &str = "0.0.0.0:7878";
=======
/// Сервер котировок - генерирует и рассылает биржевые данные клиентам.
#[derive(Parser, Debug)]
#[command(name = "quote_server")]
#[command(about = "Сервер котировок - генерирует данные и рассылает по UDP")]
struct Args {
    /// Адрес и порт TCP-сервера (например, 0.0.0.0:7878).
    #[arg(long, default_value = "0.0.0.0:7878")]
    bind_addr: String,

    /// Интервал генерации котировок (в миллисекундах).
    #[arg(long, default_value_t = QUOTE_GENERATION_INTERVAL_MS)]
    generation_interval_ms: u64,

    /// Тайм-аут ожидания PING от клиента (в секундах).
    #[arg(long, default_value_t = PING_TIMEOUT_SECS)]
    ping_timeout_secs: u64,
}
>>>>>>> Stashed changes

/// Информация об активном клиентском стриме.
struct ClientStream {
    /// Адрес, на который отправляются UDP-данные.
    target_addr: SocketAddr,
    /// Набор тикеров, на которые подписан клиент.
    tickers: HashSet<String>,
    /// Канал для отправки котировок в поток-отправитель.
    sender: Sender<StockQuote>,
    /// Флаг остановки потока.
    stop_flag: Arc<AtomicBool>,
    /// Время последнего полученного PING от клиента.
    last_ping: Arc<Mutex<Instant>>,
}

fn main() {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    // Флаг для корректного завершения всего сервера
    let running = Arc::new(AtomicBool::new(true));
    let running_ctrlc = Arc::clone(&running);

    ctrlc_setup(running_ctrlc);

    // Запускаем генератор котировок в отдельном потоке
    let (quote_tx, quote_rx) = crossbeam_channel::unbounded::<StockQuote>();
    let generator_running = Arc::clone(&running);
    let generator_handle = thread::Builder::new()
        .name("quote-generator".to_string())
        .spawn(move || {
            run_quote_generator(quote_tx, generator_running);
        })
        .expect("Не удалось запустить поток генератора котировок");

    // Список активных клиентов (защищённый мьютексом)
    let clients: Arc<Mutex<Vec<ClientStream>>> = Arc::new(Mutex::new(Vec::new()));

    // Поток-диспетчер: получает котировки от генератора и раздаёт клиентам
    let dispatcher_clients = Arc::clone(&clients);
    let dispatcher_running = Arc::clone(&running);
    let dispatcher_handle = thread::Builder::new()
        .name("dispatcher".to_string())
        .spawn(move || {
            run_dispatcher(quote_rx, dispatcher_clients, dispatcher_running);
        })
        .expect("Не удалось запустить поток диспетчера");

    // Поток мониторинга PING: проверяет тайм-ауты клиентов
    let monitor_clients = Arc::clone(&clients);
    let monitor_running = Arc::clone(&running);
    let monitor_handle = thread::Builder::new()
        .name("ping-monitor".to_string())
        .spawn(move || {
            run_ping_monitor(monitor_clients, monitor_running);
        })
        .expect("Не удалось запустить поток мониторинга PING");

    // Запускаем TCP-сервер
    let listener = TcpListener::bind(SERVER_ADDR).unwrap_or_else(|e| {
        error!("Не удалось привязаться к адресу {}: {}", SERVER_ADDR, e);
        std::process::exit(1);
    });
    // Устанавливаем неблокирующий режим для проверки флага остановки
    listener
        .set_nonblocking(true)
        .expect("Не удалось установить неблокирующий режим для TCP-сервера");

    info!("Сервер запущен на {}", SERVER_ADDR);

    while running.load(Ordering::Relaxed) {
        match listener.accept() {
            Ok((stream, addr)) => {
                info!("Новое TCP-подключение от {}", addr);
                let clients = Arc::clone(&clients);
                thread::Builder::new()
                    .name(format!("tcp-handler-{}", addr))
                    .spawn(move || {
                        handle_tcp_client(stream, addr, clients);
                    })
                    .expect("Не удалось запустить поток обработки TCP-клиента");
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                // Нет новых подключений - ждём немного и проверяем снова
                thread::sleep(Duration::from_millis(100));
            }
            Err(e) => {
                error!("Ошибка при приёме TCP-подключения: {}", e);
            }
        }
    }

    info!("Сервер завершает работу...");

    // Ждём завершения фоновых потоков
    let _ = generator_handle.join();
    let _ = dispatcher_handle.join();
    let _ = monitor_handle.join();

    info!("Сервер остановлен.");
}

/// Настройка обработчика Ctrl+C.
fn ctrlc_setup(running: Arc<AtomicBool>) {
    // Простая обработка через отдельный поток с перехватом сигнала
    thread::Builder::new()
        .name("ctrlc-handler".to_string())
        .spawn(move || {
            // Ожидаем сигнал через специальный механизм
            // Для простоты используем стандартный подход
            let _ = setup_signal_handler(running);
        })
        .ok();
}

/// Устанавливает обработчик сигналов для корректного завершения.
fn setup_signal_handler(running: Arc<AtomicBool>) {
    // На Unix используем сигналы напрямую
    #[cfg(unix)]
    {
        use std::sync::mpsc;
        let (tx, rx) = mpsc::channel();
        let _ = tx; // предотвращаем warning
                    // Простой подход: слушаем stdin для команды "quit"
        let stdin = std::io::stdin();
        let mut line = String::new();
        loop {
            line.clear();
            if stdin.read_line(&mut line).is_ok() {
                if line.trim().eq_ignore_ascii_case("quit") {
                    info!("Получена команда завершения");
                    running.store(false, Ordering::Relaxed);
                    break;
                }
            }
            if !running.load(Ordering::Relaxed) {
                break;
            }
        }
        drop(rx);
    }
}

/// Генератор котировок: создаёт данные и отправляет в канал.
fn run_quote_generator(tx: Sender<StockQuote>, running: Arc<AtomicBool>) {
    let mut generator = QuoteGenerator::new();
    let interval = Duration::from_millis(QUOTE_GENERATION_INTERVAL_MS);

    info!(
        "Генератор котировок запущен ({} тикеров)",
        generator.ticker_count()
    );

    while running.load(Ordering::Relaxed) {
        let quotes = generator.generate_all();
        for quote in quotes {
            if tx.send(quote).is_err() {
                // Канал закрыт - завершаем генератор
                warn!("Канал генератора закрыт, завершаем генерацию");
                return;
            }
        }
        thread::sleep(interval);
    }

    info!("Генератор котировок остановлен");
}

/// Диспетчер: получает котировки из канала и раздаёт подписанным клиентам.
fn run_dispatcher(
    rx: Receiver<StockQuote>,
    clients: Arc<Mutex<Vec<ClientStream>>>,
    running: Arc<AtomicBool>,
) {
    info!("Диспетчер котировок запущен");

    while running.load(Ordering::Relaxed) {
        // Используем recv_timeout для периодической проверки флага остановки
        match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(quote) => {
                let clients_guard = clients.lock().unwrap_or_else(|e| e.into_inner());
                for client in clients_guard.iter() {
                    // Отправляем только если клиент подписан на этот тикер
                    if client.tickers.contains(&quote.ticker) {
                        // Игнорируем ошибку отправки - канал мог быть закрыт
                        let _ = client.sender.send(quote.clone());
                    }
                }
            }
            Err(crossbeam_channel::RecvTimeoutError::Timeout) => continue,
            Err(crossbeam_channel::RecvTimeoutError::Disconnected) => {
                warn!("Канал генератора отключён, завершаем диспетчер");
                break;
            }
        }
    }

    info!("Диспетчер котировок остановлен");
}

/// Монитор PING: проверяет тайм-ауты клиентов и удаляет неактивных.
fn run_ping_monitor(clients: Arc<Mutex<Vec<ClientStream>>>, running: Arc<AtomicBool>) {
    let check_interval = Duration::from_secs(1);
    let timeout = Duration::from_secs(PING_TIMEOUT_SECS);

    info!(
        "Монитор PING запущен (тайм-аут: {} сек.)",
        PING_TIMEOUT_SECS
    );

    while running.load(Ordering::Relaxed) {
        thread::sleep(check_interval);

        let mut clients_guard = clients.lock().unwrap_or_else(|e| e.into_inner());
        let before_count = clients_guard.len();

        clients_guard.retain(|client| {
            let last_ping = client.last_ping.lock().unwrap_or_else(|e| e.into_inner());
            let elapsed = last_ping.elapsed();

            if elapsed > timeout {
                warn!(
                    "Клиент {} не отвечает {} сек., отключаем стрим",
                    client.target_addr,
                    elapsed.as_secs()
                );
                client.stop_flag.store(true, Ordering::Relaxed);
                false
            } else {
                true
            }
        });

        let after_count = clients_guard.len();
        if before_count != after_count {
            info!(
                "Удалено {} неактивных клиентов (осталось: {})",
                before_count - after_count,
                after_count
            );
        }
    }

    // Останавливаем все оставшиеся клиентские потоки
    let clients_guard = clients.lock().unwrap_or_else(|e| e.into_inner());
    for client in clients_guard.iter() {
        client.stop_flag.store(true, Ordering::Relaxed);
    }

    info!("Монитор PING остановлен");
}

/// Обработка TCP-клиента: парсинг команды и запуск UDP-стрима.
fn handle_tcp_client(
    mut stream: TcpStream,
    addr: SocketAddr,
    clients: Arc<Mutex<Vec<ClientStream>>>,
) {
    // Устанавливаем тайм-аут чтения TCP
    if let Err(e) = stream.set_read_timeout(Some(Duration::from_secs(30))) {
        error!("Не удалось установить тайм-аут чтения для {}: {}", addr, e);
        return;
    }

    let reader = BufReader::new(stream.try_clone().unwrap_or_else(|e| {
        error!("Не удалось клонировать TCP-поток для {}: {}", addr, e);
        panic!("Критическая ошибка клонирования TCP-потока");
    }));

    for line in reader.lines() {
        let line = match line {
            Ok(l) => l,
            Err(e) => {
                warn!("Ошибка чтения от {}: {}", addr, e);
                break;
            }
        };

        let line = line.trim().to_string();
        if line.is_empty() {
            continue;
        }

        info!("Получена команда от {}: {}", addr, line);

        match StreamCommand::parse(&line) {
            Ok(cmd) => {
                info!(
                    "Запуск стрима для {}: адрес={}, тикеры={:?}",
                    addr, cmd.target_addr, cmd.tickers
                );

                // Отправляем подтверждение клиенту
                if let Err(e) = writeln!(stream, "{}", RESPONSE_OK) {
                    error!("Не удалось отправить OK клиенту {}: {}", addr, e);
                    return;
                }

                // Создаём канал и флаги для нового клиентского стрима
                let (client_tx, client_rx) = crossbeam_channel::unbounded::<StockQuote>();
                let stop_flag = Arc::new(AtomicBool::new(false));
                let last_ping = Arc::new(Mutex::new(Instant::now()));

                let tickers_set: HashSet<String> = cmd.tickers.into_iter().collect();

                let client_stream = ClientStream {
                    target_addr: cmd.target_addr,
                    tickers: tickers_set,
                    sender: client_tx,
                    stop_flag: Arc::clone(&stop_flag),
                    last_ping: Arc::clone(&last_ping),
                };

                // Добавляем клиента в общий список
                {
                    let mut clients_guard = clients.lock().unwrap_or_else(|e| e.into_inner());
                    clients_guard.push(client_stream);
                }

                // Запускаем поток UDP-отправки для этого клиента
                let target = cmd.target_addr;
                let sender_stop = Arc::clone(&stop_flag);
                let sender_last_ping = Arc::clone(&last_ping);

                thread::Builder::new()
                    .name(format!("udp-sender-{}", target))
                    .spawn(move || {
                        run_udp_sender(client_rx, target, sender_stop, sender_last_ping);
                    })
                    .expect("Не удалось запустить поток UDP-отправки");

                // Команда обработана - закрываем TCP-соединение
                info!("TCP-соединение с {} обработано, стрим запущен", addr);
                return;
            }
            Err(e) => {
                warn!("Ошибка парсинга команды от {}: {}", addr, e);
                if let Err(write_err) = writeln!(stream, "{} {}", RESPONSE_ERR, e) {
                    error!("Не удалось отправить ERR клиенту {}: {}", addr, write_err);
                    return;
                }
            }
        }
    }
}

/// Поток UDP-отправки: отправляет котировки клиенту и слушает PING.
fn run_udp_sender(
    rx: Receiver<StockQuote>,
    target: SocketAddr,
    stop_flag: Arc<AtomicBool>,
    last_ping: Arc<Mutex<Instant>>,
) {
    // Создаём UDP-сокет для отправки данных и приёма PING
    let socket = match UdpSocket::bind("0.0.0.0:0") {
        Ok(s) => s,
        Err(e) => {
            error!("Не удалось создать UDP-сокет для клиента {}: {}", target, e);
            return;
        }
    };

    let local_addr = socket
        .local_addr()
        .unwrap_or_else(|_| "0.0.0.0:0".parse().unwrap());
    info!(
        "UDP-отправитель запущен: {} → {} (локальный порт: {})",
        local_addr,
        target,
        local_addr.port()
    );

    // Устанавливаем неблокирующий режим для возможности одновременно
    // отправлять данные и получать PING
    if let Err(e) = socket.set_nonblocking(true) {
        error!("Не удалось установить неблокирующий режим UDP: {}", e);
        return;
    }

    let mut ping_buf = [0u8; UDP_BUFFER_SIZE];

    while !stop_flag.load(Ordering::Relaxed) {
        // Проверяем входящие PING-сообщения
        match socket.recv_from(&mut ping_buf) {
            Ok((size, src_addr)) => {
                if &ping_buf[..size] == PING_MESSAGE {
                    info!("Получен PING от {} (через {})", src_addr, target);
                    let mut last = last_ping.lock().unwrap_or_else(|e| e.into_inner());
                    *last = Instant::now();
                }
            }
<<<<<<< Updated upstream

=======
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                // Нет входящих данных - это нормально
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::ConnectionReset => {
                // Windows (WSAECONNRESET, os error 10054): клиент ещё не слушает
                // или уже закрылся. ICMP "port unreachable" вернулся от предыдущего
                // send_to - безопасно игнорируем и продолжаем отправку.
            }
>>>>>>> Stashed changes
            Err(e) => {
                match e.kind() {
                    std::io::ErrorKind::WouldBlock => {
                        // Нет входящих данных — это нормально
                    }
                    std::io::ErrorKind::ConnectionReset => {
                        // Windows (WSAECONNRESET, os error 10054): клиент ещё не слушает
                        // или уже закрылся.
                    }
                    _ => {
                        warn!("Ошибка приёма UDP от {}: {}", target, e);
                    }
                }
            }
        }

        // Отправляем все доступные котировки
        loop {
            match rx.try_recv() {
                Ok(quote) => {
                    let data = quote.to_bytes();
                    if let Err(e) = socket.send_to(&data, target) {
                        warn!("Ошибка отправки UDP к {}: {}", target, e);
                        // Не прерываем - возможно, временная ошибка
                    }
                }
                Err(crossbeam_channel::TryRecvError::Empty) => break,
                Err(crossbeam_channel::TryRecvError::Disconnected) => {
                    info!("Канал клиента {} закрыт, завершаем отправку", target);
                    return;
                }
            }
        }

        // Небольшая пауза для снижения нагрузки на CPU
        thread::sleep(Duration::from_millis(10));
    }

    info!("UDP-отправитель для {} остановлен", target);
}
