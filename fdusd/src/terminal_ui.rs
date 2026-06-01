

use std::sync::{Arc, RwLock};

use binance::rest_model::AccountInformation;
use chrono::Utc;
use crossterm::{
    event::{DisableMouseCapture, EnableMouseCapture, EventStream},
    execute,
    terminal::{disable_raw_mode, enable_raw_mode, LeaveAlternateScreen, EnterAlternateScreen},
};
use mm::model::{ExtendBalance, LimitOrderBook, MmTrade};
use rust_decimal_macros::dec;
use tui::{
    backend::{Backend, CrosstermBackend},
    layout::{Constraint, Layout, Direction},
    style::{Color, Modifier, Style},
    symbols,
    widgets::{Block, Borders, Cell, Row, Table, TableState, Dataset, Chart, Axis, ListItem, List},
    Frame, Terminal, text::{Span, Spans},
};

use crate::model::{Profits, MarketBestSet};


struct App {
    state: TableState,
    //pub markets: &'a Involved,
    pub lob: LimitOrderBook,
    pub last_trade: MmTrade,
    pub chart_mid_price: Vec<(f64, f64)>,
    pub chart_limit_pair: Vec<(f64, f64)>,
}

impl App {
    fn new() -> App {
        App {
            state: TableState::default(),
            //market: market,
            lob: LimitOrderBook::new_spot(),
            last_trade: MmTrade::new(dec!(0), dec!(0), Utc::now()),
            chart_mid_price: Vec::new(),
            chart_limit_pair: Vec::new(),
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

pub struct TerminalUi {
    terminal: Terminal<CrosstermBackend<std::io::Stdout>>,
    pub reader: EventStream,
    app: App
}

impl TerminalUi {

    pub fn start() -> anyhow::Result<TerminalUi> {

        enable_raw_mode()?;
        let mut stdout = std::io::stdout();
        execute!(stdout, EnableMouseCapture)?;

        let mut stdout = std::io::stdout();
        execute!(stdout, EnterAlternateScreen, EnableMouseCapture)?;
        let backend = CrosstermBackend::new(stdout);
        let terminal = Terminal::new(backend)?;

        let reader = EventStream::new();

        Ok(TerminalUi {
            app: App::new(),
            terminal,
            reader
        })
    }

    pub fn stop(&mut self) -> anyhow::Result<()> {
        disable_raw_mode()?;
        execute!(
            self.terminal.backend_mut(),
            LeaveAlternateScreen,
            DisableMouseCapture
        )?;
        self.terminal.show_cursor()?;
        Ok(())
    }

    pub fn draw(&mut self, balances: &Arc<RwLock<AccountInformation>>, profits: &Profits, market_best_set: &MarketBestSet) -> anyhow::Result<()> {
        self.terminal.draw(|f| ui(f, &mut self.app, balances, profits, market_best_set))?;
        Ok(())
    }

}

fn ui<B: Backend>(f: &mut Frame<B>, app: &mut App, balances: &Arc<RwLock<AccountInformation>>, profits: &Profits, market_best_set: &MarketBestSet) {
    let main_layout = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Percentage(40), Constraint::Percentage(60)].as_ref())
        .split(f.size());

    let x_labels = vec![
        Span::styled(
            "Time",
            Style::default().add_modifier(Modifier::BOLD),
        ),
        Span::raw(format!("{}", 123)),
        Span::styled(
            format!("{}", 34),
            Style::default().add_modifier(Modifier::BOLD),
        ),
    ];
    let datasets = vec![
        Dataset::default()
            .name("Limit pair")
            .marker(symbols::Marker::Dot)
            .style(Style::default().fg(Color::Cyan))
            .data(&app.chart_limit_pair),
        Dataset::default()
            .name("Mid price")
            .marker(symbols::Marker::Braille)
            .style(Style::default().fg(Color::Yellow))
            .data(&app.chart_mid_price),
    ];
    
    let chart = Chart::new(datasets)
        .block(
            Block::default()
                .title(Span::styled(
                    "Market maker",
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
                .bounds([0.0, 20.0]),
        )
        .y_axis(
            Axis::default()
                .title("Y Axis")
                .style(Style::default().fg(Color::Gray))
                .labels(vec![
                    Span::styled("-20", Style::default().add_modifier(Modifier::BOLD)),
                    Span::raw("0"),
                    Span::styled("20", Style::default().add_modifier(Modifier::BOLD)),
                ])
                .bounds([-20.0, 20.0]),
        );
    f.render_widget(chart, main_layout[0]);

    let selected_style = Style::default().add_modifier(Modifier::REVERSED);
    let normal_style = Style::default().bg(Color::Blue);
    let header_cells = ["Market", "Bid Qty", "Bid", "Ask", "Ask Qty"]
        .iter()
        .map(|h| Cell::from(*h).style(Style::default().fg(Color::Red)));
    let header = Row::new(header_cells)
        .style(normal_style)
        .height(1);
        //.bottom_margin(1);

/*     let mut row = 0;
    let rows = app.lob.bids.iter().rev().take(20).zip(app.lob.asks.iter()).map(|((bid_price, bid_size), (aks_price, ask_size))| {
        row += 1;
        let cells = vec![
            Cell::from(row.to_string()),
            Cell::from(bid_size.to_string()),
            Cell::from(bid_price.to_string()),
            Cell::from(aks_price.to_string()),
            Cell::from(ask_size.to_string()),
        ];
        Row::new(cells).height(1 as u16)
    }); */

    let all_markets = market_best_set.get_markets();
    let rows = all_markets.iter().map(|m| {
        let cells = vec![
            Cell::from(m.market.name.clone()),
            Cell::from(m.best_book.bid_quantity().to_string()),
            Cell::from(m.best_book.bid_price().to_string()),
            Cell::from(m.best_book.ask_price().to_string()),
            Cell::from(m.best_book.ask_quantity().to_string()),
        ];
        Row::new(cells).height(1_u16)
    });



    let chunks = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(50), Constraint::Percentage(50)].as_ref())
        .split(main_layout[1]);

    let t = Table::new(rows)
        .header(header)
        .block(Block::default().borders(Borders::ALL).title("Limit Order Book"))
        .highlight_style(selected_style)
        .highlight_symbol(">> ")
        .widths(&[
            Constraint::Percentage(20),
            Constraint::Percentage(20),
            Constraint::Percentage(20),
            Constraint::Percentage(20),
            Constraint::Percentage(20),
            //Constraint::Length(30),
            //Constraint::Min(10),
        ]);
    f.render_stateful_widget(t, chunks[1], &mut app.state);



    let mut lines: Vec<ListItem> = vec![];
    //lines.push(Spans::from(Span::styled(
    //    "Lorem ipsum dolor sit amet, consectetur adipiscing elit.",
    //    Style::default().add_modifier(Modifier::ITALIC),
    //)));
    //ListItem::new(lines).style(Style::default().fg(Color::Black).bg(Color::White));

    let header = Spans::from(vec![
        Span::styled(format!("{:<9}", 3), Style::default().fg(Color::Magenta)),
        Span::raw(" "),
        Span::styled(
            "2020-01-01 10:00:00",
            Style::default().add_modifier(Modifier::ITALIC),
        ),
    ]);

    let log1 = Spans::from(vec![Span::raw(format!("Potential buy_tusd_sell_fdusd profit: {}", profits.last_profit_buy_tusd_sell_fdusd))]);

    let profit_txt = Spans::from(vec![Span::raw(format!("Potential sell_tusd_buy_fdusd profit: {}", profits.last_profit_sell_tusd_buy_fdusd))]);
    let profit = profits.last_profit_sell_tusd_buy_fdusd;
    let com = profits.last_commission_sell_btc_tusd;
    let no_com = profits.profit_sell_tusd_buy_fdusd_no_comm;
    let profit_line = Spans::from(vec![Span::raw(format!("profit       : {:?}", profit))]);
    let profit_line_no_com = Spans::from(vec![Span::raw(format!("profit no com: {:?}", no_com))]);
    let com_line = Spans::from(vec![Span::raw(format!("commission   : {:?}", com))]);

    let total1 = profits.total_profit_buy_tusd_sell_fdusd;
    let total1 = Spans::from(vec![Span::raw(format!("Total potential buy_tusd_sell_fdusd profit: {}", total1))]);

    let total2 = profits.total_profit_sell_tusd_buy_fdusd;
    let total2 = Spans::from(vec![Span::raw(format!("Total potential sell_tusd_buy_fdusd profit: {}", total2))]);

    let total_no_com = profits.total_profit_sell_tusd_buy_fdusd_no_comm;
    let total_no_com = Spans::from(vec![Span::raw(format!("Total potential sell_tusd_buy_fdusd profit (no comm): {}", total_no_com))]);

    let balance_format = {
        let lock = balances.read().unwrap();
        lock.format()
    };
    let balances = Spans::from(vec![Span::raw(format!("Balance: {}", balance_format))]);

    let item = ListItem::new(vec![
        Spans::from("-".repeat(chunks[0].width as usize)),
        header,
        Spans::from(""),
        log1,
        profit_txt,
        profit_line,
        profit_line_no_com,
        com_line,
        total1,
        total2,
        total_no_com,
        balances
    ]);
    lines.push(item);

    lines.push(ListItem::new(vec![Spans::from(format!("Avg spread BTCFDUSD: {}", profits.btc_fdusd_avg_spread()))]));
    lines.push(ListItem::new(vec![Spans::from(format!("Mid price: {}", app.lob.mid_price()))]));
    lines.push(ListItem::new(vec![Spans::from(format!("Last price: {:?}({:?}) {:?}", app.last_trade.price, app.last_trade.size, app.last_trade.time))]));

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