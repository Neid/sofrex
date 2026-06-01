

use std::time::Duration;
use futures::StreamExt;
use chrono::{DateTime, Utc};
use crossterm::{
    event::{DisableMouseCapture, EnableMouseCapture, Event, EventStream, KeyCode, KeyModifiers},
    execute,
    terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen},
};
use mm::model::StrategyMarket;
use rust_decimal_macros::dec;
use tokio::sync::{mpsc, watch};
use ratatui::{
    backend::CrosstermBackend, layout::{Constraint, Direction, Layout}, style::{Color, Modifier, Style}, symbols, text::{Line, Span}, widgets::{Axis, Block, Borders, Cell, Chart, Dataset, List, ListItem, Row, Table, TableState}, Frame, Terminal
};
use tracing::debug;

use mm::model::{BestBook, BidsAsks, LimitOrderBook, MmTrade};

#[derive(Debug)]
pub enum TerminalData {
    BestBook(BestBook),
    BidsAsks(Box<LimitOrderBook>),
    LastTrade(MmTrade),
}


struct App {
    state: TableState,
    pub lob: Box<LimitOrderBook>,
    pub last_trade: MmTrade,
    pub market: BidsAsks,
    pub ref_market: BidsAsks,
    //pub kucoin_fut: BidsAsks,

    pub sniping_last_diff: f64,
    pub markets_diff: Vec<f64>

}

impl App {
    fn new(market: StrategyMarket, ref_market: StrategyMarket) -> App {
        //assert!(markets.len() == 3, "Expected 3 markets, got {}", markets.len());
        //let kucoin_fut = markets.pop().expect("Expected at least one market for Kucoin futures");
        //let bnc_fut = markets.pop().expect("Expected at least one market for BNC futures");
        //let bnc_spot = markets.pop().expect("Expected at least one market for BNC spot");
        App {
            state: TableState::default(),
            lob: Box::new(LimitOrderBook::new_spot()),
            last_trade: MmTrade::new(dec!(0), dec!(0), Utc::now()),
            market: BidsAsks::new(market),
            ref_market: BidsAsks::new(ref_market),
            //kucoin_fut: BidsAsks::new(kucoin_fut),
            sniping_last_diff: 0.0,
            markets_diff: Vec::new(),
        }
    }
}

pub async fn terminal_ui(mut shutdown_rx_ib: watch::Receiver<bool>, mut tr_data_rx: mpsc::Receiver<TerminalData>, market: StrategyMarket, ref_market: StrategyMarket) -> anyhow::Result<()> {

    enable_raw_mode()?;
    let mut stdout = std::io::stdout();
    execute!(stdout, EnableMouseCapture)?;

    let mut stdout = std::io::stdout();
    execute!(stdout, EnterAlternateScreen, EnableMouseCapture)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let mut reader = EventStream::new();

    let mut app = App::new(market, ref_market);


    let mut interval = tokio::time::interval(Duration::from_millis(500));
    terminal.draw(|f| ui(f, &mut app))?;

    loop {

        tokio::select! {
            /*
            _ = signal::ctrl_c() => {
                debug!("ctrl-c received");
                //shutdown_tx.send(true).unwrap();
            }
            */
            _ = interval.tick() => {
                terminal.draw(|f| ui(f, &mut app))?;
            }
            _ = shutdown_rx_ib.changed() => {
                debug!("shutdown received - break terminal loop");
                break;
            }
            msg = tr_data_rx.recv() => {
                //debug!("Received: {:?}", msg);
                if let Some(msg) = msg {
                    match msg {
                        TerminalData::BestBook(bb) => {

                            if bb.matches_market(&app.market.market) {
                                app.market.add(&bb);
                            } else if bb.matches_market(&app.ref_market.market) {
                                app.ref_market.add(&bb);
                            } else {  // not interested in other markets
                                //error!("Received BestBook for unknown market: {:?}", bb);
                                continue;
                            }

                            let last_bid = app.market.last_bid_price();
                            let last_ref = app.ref_market.last_wmid(); //last_ask_price();

                            app.sniping_last_diff = last_bid - last_ref;
                            app.markets_diff.push(app.sniping_last_diff);
                            if app.markets_diff.len() > 10000 {
                                app.markets_diff.remove(0);
                            }

                        }
                        TerminalData::BidsAsks(lob) => {
                            app.lob = lob;
                            //app.chart_mid_price.push((app.lob.time, app.lob.mid_price()));
                            //app.chart_limit_pair.push((app.lob.time, app.lob.limit_pair()));
                        },
                        TerminalData::LastTrade(_trade) => {
                            // app.perp_asks.push((trade.time.timestamp_millis() as f64, trade.price.to_f64().unwrap()));
                            // if app.perp_asks.len() > 1000 {
                            //     app.perp_asks.remove(0);
                            // }
                        },
                    }
                }
            }
            event = reader.next() => {
                //debug!("event received from crossterminal: {:?}", event);
                if let Some(Ok(event)) = event
                    && let Event::Key(key) = event {
                        match key.code {
                            KeyCode::Char('q') => {
                                debug!("q received");
                                break;
                            },
                            KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                                debug!("ctrl-c received");
                                break;
                            },
                            KeyCode::Down => debug!("DOWN received"),
                            KeyCode::Up => debug!("UP received"),
                            _ => {}
                        }
                    }
            }
        };
    }

    // restore terminal
    disable_raw_mode()?;
    execute!(
        terminal.backend_mut(),
        LeaveAlternateScreen,
        DisableMouseCapture
    )?;
    terminal.show_cursor()?;

    Ok(())

}

fn ui(f: &mut Frame, app: &mut App) {
    let main_layout = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Percentage(60), Constraint::Percentage(40)].as_ref())
        .split(f.area());

    let min_time_spot = app.market.min_time();
    let max_time_spot = app.market.max_time();
    let min_time_perp = app.ref_market.min_time();
    let max_time_perp = app.ref_market.max_time();
    let min_time = min_time_spot.min(min_time_perp);
    let max_time = max_time_spot.max(max_time_perp);
    
    let min_price_spot = app.market.min_price();
    let max_price_spot = app.market.max_price();
    let min_price_perp = app.ref_market.min_price();
    let max_price_perp = app.ref_market.max_price();
    let min_price = min_price_spot.min(min_price_perp);
    let max_price = max_price_spot.max(max_price_perp);

    let date_from = DateTime::from_timestamp_millis(min_time as i64).unwrap_or_default();
    let date_to = DateTime::from_timestamp_millis(max_time as i64).unwrap_or_default();
    let x_labels = vec![
        Span::raw(format!("{}", date_from.format("%H:%M:%S"))),
        Span::styled(
            format!("{}", date_to.format("%H:%M:%S")),
            Style::default().add_modifier(Modifier::BOLD),
        ),
    ];
    let datasets = vec![
        Dataset::default()
            .name("Spot asks")
            .marker(symbols::Marker::Braille)
            .style(Style::default().fg(Color::Red))
            .data(app.market.asks()),
        Dataset::default()
            .name("Spot bids")
            .marker(symbols::Marker::Braille)
            .style(Style::default().fg(Color::Green))
            .data(app.market.bids()),
        Dataset::default()
            .name("Perp asks")
            .marker(symbols::Marker::Dot)
            .style(Style::default().fg(Color::Yellow))
            .data(app.ref_market.asks()),
        Dataset::default()
            .name("Perp bids")
            .marker(symbols::Marker::Dot)
            .style(Style::default().fg(Color::Cyan))
            .data(app.ref_market.bids()),
        Dataset::default()
            .name("Perp weighted mid")
            .marker(symbols::Marker::Dot)
            .style(Style::default().fg(Color::White))
            .data(app.ref_market.wmid()),
    ];
   

    let chart = Chart::new(datasets)
        .block(
            Block::default()
                .title(Span::styled(
                    "Sniping",
                    Style::default()
                        .fg(Color::Cyan)
                        .add_modifier(Modifier::BOLD),
                ))
                .borders(Borders::ALL),
        )
        .x_axis(
            Axis::default()
                .title("Time")
                .style(Style::default().fg(Color::Gray))
                .labels(x_labels)
                .bounds([min_time, max_time]),
        )
        .y_axis(
            Axis::default()
                .title("Price")
                .style(Style::default().fg(Color::Gray))
                .labels(vec![
                    //Span::styled("-20", Style::default().add_modifier(Modifier::BOLD)),
                    Span::raw(format!("{:.2}",min_price)),
                    Span::raw(format!("{:.2}",max_price)),
                    //Span::styled("20", Style::default().add_modifier(Modifier::BOLD)),
                ])
                .bounds([min_price, max_price]),
        );
    f.render_widget(chart, main_layout[0]);

    let selected_style = Style::default().add_modifier(Modifier::REVERSED);
    let normal_style = Style::default().bg(Color::Blue);
    let header_cells = ["Row", "Bid Qty", "Bid", "Spread", "Ask", "Ask Qty"]
        .iter()
        .map(|h| Cell::from(*h).style(Style::default().fg(Color::Red)));
    let header = Row::new(header_cells)
        .style(normal_style)
        .height(1);
        //.bottom_margin(1);

    let mut row = 0;
    let rows = app.lob.bids.iter().zip(app.lob.asks.iter()).map(|((bid_price, bid_size), (aks_price, ask_size))| {
        row += 1;
        let cells = vec![
            Cell::from(row.to_string()),
            Cell::from(bid_size.to_string()),
            Cell::from(bid_price.to_string()),
            Cell::from((aks_price - bid_price).to_string()),
            Cell::from(aks_price.to_string()),
            Cell::from(ask_size.to_string()),
        ];
        Row::new(cells).height(1_u16)
    });

    let chunks = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(50), Constraint::Percentage(50)].as_ref())
        .split(main_layout[1]);

    let t = Table::new(
        rows,
        [
            Constraint::Percentage(20),
            Constraint::Percentage(20),
            Constraint::Percentage(20),
            Constraint::Percentage(20),
            Constraint::Percentage(20),
            //Constraint::Length(30),
            //Constraint::Min(10),
        ]
    )
        .header(header)
        .block(Block::default().borders(Borders::ALL).title("Limit Order Book"))
        .row_highlight_style(selected_style)
        .highlight_symbol(">> ");
    f.render_stateful_widget(t, chunks[1], &mut app.state);



    let mut lines: Vec<ListItem> = vec![];
    //lines.push(Spans::from(Span::styled(
    //    "Lorem ipsum dolor sit amet, consectetur adipiscing elit.",
    //    Style::default().add_modifier(Modifier::ITALIC),
    //)));
    //ListItem::new(lines).style(Style::default().fg(Color::Black).bg(Color::White));

    let header = Line::from(vec![
        Span::styled(format!("{:<9}", 3), Style::default().fg(Color::Magenta)),
        Span::raw(" "),
        Span::styled(
            "2020-01-01 10:00:00",
            Style::default().add_modifier(Modifier::ITALIC),
        ),
    ]);

    let log = Line::from(vec![Span::raw(format!("Market: {}", "SOLUSDC"))]);

    let item = ListItem::new(vec![
        Line::from("-".repeat(chunks[0].width as usize)),
        header,
        Line::from(""),
        log,
    ]);
    lines.push(item);

    let sniping_min = app.markets_diff.iter().min_by(|&a, &b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal)).copied().unwrap_or_default();
    let sniping_max = app.markets_diff.iter().max_by(|&a, &b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal)).copied().unwrap_or_default();

    lines.push(ListItem::new(vec![Line::from(format!("Sniping last diff (market - ref_market): {:.4}", app.sniping_last_diff))]));
    lines.push(ListItem::new(vec![Line::from(format!("Sniping avg: {:.4}", app.markets_diff.iter().sum::<f64>() / app.markets_diff.len() as f64))]));
    lines.push(ListItem::new(vec![Line::from(format!("Sniping min: {}", sniping_min))]));
    lines.push(ListItem::new(vec![Line::from(format!("Sniping max: {}", sniping_max))]));
    lines.push(ListItem::new(vec![Line::from(format!("Last price: {:?}({:?}) {:?}", app.last_trade.price, app.last_trade.size, app.last_trade.time))]));
    

    let list = List::new(lines)
        .block(Block::default().borders(Borders::ALL).title("Current details"))
        .highlight_style(
            Style::default()
                .bg(Color::LightGreen)
                .add_modifier(Modifier::BOLD),
        )
        .highlight_symbol(">> ");

    f.render_widget(list, chunks[0]);

}