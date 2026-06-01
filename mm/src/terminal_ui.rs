

use std::time::Duration;

use chrono::{DateTime, Utc};
use crossterm::{
    event::{DisableMouseCapture, EnableMouseCapture, Event, EventStream, KeyCode, KeyModifiers},
    execute,
    terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen},
};
use futures::StreamExt;
use rust_decimal_macros::dec;
use num::ToPrimitive;
use tokio::sync::{mpsc, watch};
use ratatui::{
    backend::CrosstermBackend, layout::{Constraint, Direction, Layout}, style::{Color, Modifier, Style}, symbols, text::{Line, Span}, widgets::{Axis, Block, Borders, Cell, Chart, Dataset, List, ListItem, Row, Table, TableState}, Frame, Terminal
};
use tracing::debug;

use crate::{model::{BestBook, LimitOrderBook, StrategyMarket, MmTrade}, strategy::simple::StrategyStep};

#[derive(Debug)]
pub enum TerminalData {
    BestBook(BestBook),
    BidsAsks(Box<LimitOrderBook>),
    LastTrade(MmTrade),
    StrategyStep(Box<StrategyStep>)
}

struct App<'a> {
    state: TableState,
    pub market: &'a StrategyMarket,
    pub lob: Box<LimitOrderBook>,
    pub last_trade: MmTrade,
    pub chart_bids: Vec<(f64, f64)>,
    pub chart_asks: Vec<(f64, f64)>,
    pub chart_mid_price: Vec<(f64, f64)>,
    pub chart_last_trade: Vec<(f64, f64)>,
    //pub chart_limit_pair: Vec<(f64, f64)>
}

impl<'a> App<'a> {
    fn new(market: &'a StrategyMarket) -> App<'a> {
        App {
            state: TableState::default(),
            market,
            lob: Box::new(LimitOrderBook::new_spot()),
            last_trade: MmTrade::new(dec!(0), dec!(0), Utc::now()),
            chart_bids: Vec::new(),
            chart_asks: Vec::new(),
            chart_mid_price: Vec::new(),
            chart_last_trade: Vec::new(),
            //chart_limit_pair: Vec::new(),
        }
    }
    pub fn _next(&mut self) {
        let i = match self.state.selected() {
            Some(i) => {
                if i >= self.lob.len() - 1 {
                    0
                } else {
                    i + 1
                }
            }
            None => 0,
        };
        self.state.select(Some(i));
    }

    pub fn _previous(&mut self) {
        let i = match self.state.selected() {
            Some(i) => {
                if i == 0 {
                    self.lob.len() - 1
                } else {
                    i - 1
                }
            }
            None => 0,
        };
        self.state.select(Some(i));
    }
}

pub async fn terminal_ui(market: &StrategyMarket, mut shutdown_rx_ib: watch::Receiver<bool>, mut tr_data_rx: mpsc::Receiver<TerminalData>) -> anyhow::Result<()> {

    enable_raw_mode()?;
    let mut stdout = std::io::stdout();
    execute!(stdout, EnableMouseCapture)?;

    let mut stdout = std::io::stdout();
    execute!(stdout, EnterAlternateScreen, EnableMouseCapture)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let mut reader = EventStream::new();

    let mut app = App::new(market);


    let mut interval = tokio::time::interval(Duration::from_millis(250));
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
                            //app.lob = lob;
                            let mid_price = bb.mid_price().to_f64().unwrap();
                            let bb_time = bb.server_time.timestamp_millis() as f64;

                            match app.chart_mid_price.last() {
                                Some((time, price)) if bb_time - *time > f64::EPSILON && (mid_price - *price).abs() > f64::EPSILON => {
                                    app.chart_mid_price.push((bb_time, mid_price));
                                },
                                Some(_) => {}, // do nothing
                                None => app.chart_mid_price.push((bb_time, mid_price)) // first element
                            }

                            let bid_price = bb.bid_price_f64();
                            match app.chart_bids.last() {
                                Some((time, price)) if bb_time - *time > f64::EPSILON && (bid_price - *price).abs() > f64::EPSILON => {
                                    app.chart_bids.push((bb_time, bid_price));
                                },
                                Some(_) => {}, // do nothing
                                None => app.chart_bids.push((bb_time, bid_price)) // first element
                            }

                            let ask_price = bb.ask_price_f64();
                            match app.chart_asks.last() {
                                Some((time, price)) if bb_time - *time > f64::EPSILON && (ask_price - *price).abs() > f64::EPSILON => {
                                    app.chart_asks.push((bb_time, ask_price));
                                },
                                Some(_) => {}, // do nothing
                                None => app.chart_asks.push((bb_time, ask_price)) // first element
                            }

                            if app.chart_mid_price.len() > 1000 {
                                app.chart_mid_price.remove(0);
                            }
                            if app.chart_bids.len() > 1000 {
                                app.chart_bids.remove(0);
                            }
                            if app.chart_asks.len() > 1000 {
                                app.chart_asks.remove(0);
                            }
                        }
                        TerminalData::BidsAsks(lob) => {
                            app.lob = lob;
                            //app.chart_mid_price.push((app.lob.time, app.lob.mid_price()));
                            //app.chart_limit_pair.push((app.lob.time, app.lob.limit_pair()));
                        },
                        TerminalData::LastTrade(trade) => {
                            app.chart_last_trade.push((trade.time.timestamp_millis() as f64, trade.price.to_f64().unwrap()));
                            if app.chart_last_trade.len() > 1000 {
                                app.chart_last_trade.remove(0);
                            }
                        },
                        TerminalData::StrategyStep(_current_step) => {
                            
                        }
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

    let date_from = DateTime::from_timestamp_millis(app.chart_mid_price.first().unwrap_or(&(0.0,0.0)).0 as i64).unwrap_or_default();
    let date_to = DateTime::from_timestamp_millis(app.chart_mid_price.last().unwrap_or(&(0.0,0.0)).0 as i64).unwrap_or_default();
    let x_labels = vec![
        Span::raw(format!("{}", date_from.format("%H:%M:%S"))),
        Span::styled(
            format!("{}", date_to.format("%H:%M:%S")),
            Style::default().add_modifier(Modifier::BOLD),
        ),
    ];
    let datasets = vec![
        Dataset::default()
            .name("Bids")
            .marker(symbols::Marker::Braille)
            .style(Style::default().fg(Color::Green))
            .data(&app.chart_bids),
        Dataset::default()
            .name("Asks")
            .marker(symbols::Marker::Braille)
            .style(Style::default().fg(Color::Red))
            .data(&app.chart_asks),
        Dataset::default()
            .name("Last trade")
            .marker(symbols::Marker::Dot)
            .style(Style::default().fg(Color::Cyan))
            .data(&app.chart_last_trade),
        //Dataset::default()
        //    .name("Mid price")
        //    .marker(symbols::Marker::Braille)
        //    .style(Style::default().fg(Color::Yellow))
        //    .data(&app.chart_mid_price),
    ];

    let min_time = app.chart_mid_price.iter().map(|(time, _)| time).min_by(|a, b| a.partial_cmp(b).unwrap()).unwrap_or(&0.0);
    let max_time = app.chart_mid_price.iter().map(|(time, _)| time).max_by(|a, b| a.partial_cmp(b).unwrap()).unwrap_or(&0.0);
    
    let min_price = app.chart_bids.iter().map(|(_, price)| price).min_by(|a, b| a.partial_cmp(b).unwrap()).unwrap_or(&0.0);
    let max_price = app.chart_asks.iter().map(|(_, price)| price).max_by(|a, b| a.partial_cmp(b).unwrap()).unwrap_or(&0.0);
    let chart = Chart::new(datasets)
        .block(
            Block::default()
                .title(Span::styled(
                    app.market.name_clone(),
                    Style::default()
                        .fg(Color::Cyan)
                        .add_modifier(Modifier::BOLD),
                ))
                .borders(Borders::ALL),
        )
        .x_axis(
            Axis::default()
                .title("X Axis")
                .style(Style::default().fg(Color::Gray))
                .labels(x_labels)
                .bounds([*min_time, *max_time]),
        )
        .y_axis(
            Axis::default()
                .title("Y Axis")
                .style(Style::default().fg(Color::Gray))
                .labels(vec![
                    //Span::styled("-20", Style::default().add_modifier(Modifier::BOLD)),
                    Span::raw(format!("{:.2}",min_price)),
                    Span::raw(format!("{:.2}",max_price)),
                    //Span::styled("20", Style::default().add_modifier(Modifier::BOLD)),
                ])
                .bounds([*min_price, *max_price]),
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

    let log = Line::from(vec![Span::raw(format!("Market: {}", app.market.name))]);

    let item = ListItem::new(vec![
        Line::from("-".repeat(chunks[0].width as usize)),
        header,
        Line::from(""),
        log,
    ]);
    lines.push(item);

    lines.push(ListItem::new(vec![Line::from(format!("Mid price: {}", app.lob.mid_price()))]));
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