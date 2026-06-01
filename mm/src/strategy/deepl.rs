// EXPERIMENTAL: a deep reinforcement-learning (A2C) market-making sketch.
//
// This file is intentionally not wired into the build (it is not declared in
// strategy/mod.rs) and is kept here as a research sketch. It depends on `tch`
// (libtorch) and is not maintained against the current strategy traits.

use rust_decimal::Decimal;
use tch::{Kind::Float, Tensor, nn};
use tch::nn::{VarStore, Optimizer, OptimizerConfig, Sequential};

use crate::model::Command;


struct EnvironmentState {
    lob_levels: Vec<f64>, // LOB levels rendered as stationary prices
    cumulative_notional: Vec<f64>, // Cumulative notional value at each price level
    imbalances: Vec<f64>, // Imbalances for cumulative notionals
    order_inflow_imbalances: Vec<f64>, // Order inflow imbalances at LOB levels
    spread: f64, // The spread between the best bid and ask prices
    price_momentum: f64, // Custom price momentum indicator
    trade_flow_imbalance: f64, // Custom trade flow imbalance indicator
    reward: f64, // Environmental reward signal
}

impl EnvironmentState {
    fn new() -> EnvironmentState {
        EnvironmentState {
            lob_levels: vec![0.0; 30],
            cumulative_notional: vec![0.0; 30],
            imbalances: vec![0.0; 30],
            order_inflow_imbalances: vec![0.0; 30],
            spread: 0.0,
            price_momentum: 0.0,
            trade_flow_imbalance: 0.0,
            reward: 0.0,
        }
    }
    fn update_environment_state(state: &mut EnvironmentState, lob: &LimitOrderBook) {

        let midpoint = (lob.best_bid().unwrap_or(0.0) + lob.best_ask().unwrap_or(0.0)) / 2.0;
        // update price level distance to midpoint
        for i in 0..15 {
            let bid_distance = midpoint - lob.bid(i).map_or(midpoint, |order| order.price);
            let ask_distance = lob.ask(i).map_or(midpoint, |order| order.price) - midpoint;
            state.price_level_distance[i] = bid_distance;
            state.price_level_distance[i + 15] = ask_distance;
        }

        // update cumulative notional value at each price level
        for i in 0..15 {
            let bid_notional = lob.bid(i).map_or(0.0, |order| order.price * order.quantity);
            let ask_notional = lob.ask(i).map_or(0.0, |order| order.price * order.quantity);
            state.cumulative_notional[i] += bid_notional;
            state.cumulative_notional[i + 15] += ask_notional;
        }

        // update notional imbalance at each price level
        for i in 0..15 {
            let bid_notional = lob.bid(i).map_or(0.0, |order| order.price * order.quantity);
            let ask_notional = lob.ask(i).map_or(0.0, |order| order.price * order.quantity);
            state.notional_imbalance[i] = bid_notional - ask_notional;
            state.notional_imbalance[i + 15] = ask_notional - bid_notional;
        }


        // update stationary prices at each price level
        for i in 0..15 {
            state.price_levels[i] = lob.bid(i).map_or(0.0, |order| order.price);
            state.price_levels[i + 15] = lob.ask(i).map_or(0.0, |order| order.price);
        }
        // update cumulative notional value at each price level
        for i in 0..15 {
            let bid_notional = lob.bid(i).map_or(0.0, |order| order.price * order.quantity);
            let ask_notional = lob.ask(i).map_or(0.0, |order| order.price * order.quantity);
            state.cumulative_notional[i] += bid_notional;
            state.cumulative_notional[i + 15] += ask_notional;
        }
        // update notional imbalance at each price level
        for i in 0..15 {
            let bid_notional = lob.bid(i).map_or(0.0, |order| order.price * order.quantity);
            let ask_notional = lob.ask(i).map_or(0.0, |order| order.price * order.quantity);
            state.notional_imbalance[i] = bid_notional - ask_notional;
            state.notional_imbalance[i + 15] = ask_notional - bid_notional;
        }
        // update order flow imbalance at each price level
        for i in 0..15 {
            let bid_order_flow = order_flow.bid(i);
            let ask_order_flow = order_flow.ask(i);
            state.order_flow_imbalance[i] = bid_order_flow - ask_order_flow;
            state.order_flow_imbalance[i + 15] = ask_order_flow - bid_order_flow;
        }
        // update spread between best bid and ask prices
        state.spread = lob.best_ask().unwrap_or(0.0) - lob.best_bid().unwrap_or(0.0);
        // update custom price momentum indicator
        state.price_momentum = calculate_price_momentum(&state.price_levels);

    }

    fn calculate_price_momentum(price_levels: &[f64]) -> f64 {
        let mut momentum = 0.0;
        for i in 1..price_levels.len() {
            momentum += (price_levels[i] - price_levels[i - 1]).abs();
        }
        momentum / (price_levels.len() - 1) as f64
    }
}


struct AgentState {
    inventory_ratio: [f64; 2], // Percentage of inventory utilized
    total_pnl: f64, // Total profit-and-loss
    unrealized_pnl: f64, // Unrealized profit-and-loss
    order_distances: Vec<f64>, // Distance for each open order to midpoint price
    order_progress: Vec<f64>, // Custom function to measure the progress of an order's position in the queue and partial executions
}

impl AgentState {
    fn new() -> AgentState {
        AgentState {
            inventory_ratio: [0.0, 0.0],
            total_pnl: 0.0,
            unrealized_pnl: 0.0,
            order_distances: vec![0.0; MAX_NUM_ORDERS],
            order_progress: vec![0.0; MAX_NUM_ORDERS],
        }
    }

    fn update_agent_state(state: &mut AgentState, inventory: f64, pnl: f64, open_orders: &[Order]) {
        // update percentage of inventory utilized
        state.inventory_ratio[0] = inventory / MAX_INVENTORY;
        state.inventory_ratio[1] = 1.0 - state.inventory_ratio[0];
        // update total profit-and-loss
        state.total_pnl = pnl;
        // update unrealized profit-and-loss
        state.unrealized_pnl = calculate_unrealized_pnl(open_orders);
        // update distance for each open order to midpoint price
        for order in open_orders {
            let distance = order_distance_to_midpoint(order);
            if order.side == OrderSide::Bid {
                state.order_distance[0] = distance;
            } else {
                state.order_distance[1] = distance;
            }
        }
        // update custom function to measure the progress of an order's position in the queue and partial executions
        state.order_progress = calculate_order_progress(open_orders);
    }
}

const NUM_ACTIONS: usize = 17;

enum Action {
    NoAction,
    PlaceLimitOrder(Order),
    CancelLimitOrder(OrderId),
    ModifyLimitOrder(OrderId, Order),
    MarketOrder(f64),
}

fn get_action_space() -> Vec<Action> {
    let mut actions = Vec::with_capacity(NUM_ACTIONS);
    actions.push(Action::NoAction);
    for i in 0..15 {
        actions.push(Action::PlaceLimitOrder(Order::new_bid(i, 0.0)));
        actions.push(Action::PlaceLimitOrder(Order::new_ask(i, 0.0)));
        actions.push(Action::CancelLimitOrder(i as u64));
        actions.push(Action::ModifyLimitOrder(i as u64, Order::new_bid(i, 0.0)));
        actions.push(Action::ModifyLimitOrder(i as u64, Order::new_ask(i, 0.0)));
    }
    actions.push(Action::MarketOrder(0.0));
    actions
}


use tch::{nn, Tensor};

struct FunctionApproximator {
    shared_layer: nn::Linear,
    policy_layer: nn::Linear,
    value_layer: nn::Linear,
}


/*
In this example, the `FunctionApproximator` struct represents the neural network used to approximate the policy and value functions in the DRLMM framework. 

The `new` function initializes the neural network with a shared layer, a policy layer, and a value layer, using the `nn::linear`
 function from the `tch` crate to create linear layers with the specified input and output sizes. 

The `forward` function takes a `Tensor` input `x` representing the agent's state space, and applies the shared layer,
policy layer, and value layer to obtain the policy and value outputs. 

The shared layer uses the ReLU activation function, while the policy layer uses the softmax activation function to obtain a probability distribution
 over the possible actions. 

The `softmax` function is applied along the last dimension of the tensor, which corresponds to the action dimension. 

The value output is a scalar representing the expected future reward for the current state.
 */
impl FunctionApproximator {
    fn new(vs: &nn::Path) -> FunctionApproximator {
        let shared_layer = nn::linear(vs, INPUT_SIZE, SHARED_LAYER_SIZE, Default::default());
        let policy_layer = nn::linear(vs, SHARED_LAYER_SIZE, NUM_ACTIONS, Default::default());
        let value_layer = nn::linear(vs, SHARED_LAYER_SIZE, 1, Default::default());
        FunctionApproximator {
            shared_layer,
            policy_layer,
            value_layer,
        }
    }

    fn forward(&self, x: &Tensor) -> (Tensor, Tensor) {
        let shared = x.apply(&self.shared_layer).relu();
        let policy = shared.apply(&self.policy_layer).softmax(-1);
        let value = shared.apply(&self.value_layer);
        (policy, value)
    }
}


use tch::{nn, Tensor};

struct A2C {
    function_approximator: FunctionApproximator,
    optimizer: nn::Optimizer<nn::Adam>,
}

impl A2C {
    fn new(vs: &nn::Path) -> A2C {
        let function_approximator = FunctionApproximator::new(vs);
        let optimizer = nn::Adam::default().build(&function_approximator.parameters(), 1e-4).unwrap();
        A2C {
            function_approximator,
            optimizer,
        }
    }

    fn update(&mut self, batch: &Batch) -> (f64, f64) {
        let (policy, value) = self.function_approximator.forward(&batch.states);
        let advantages = batch.advantages();
        let returns = batch.returns();
        let value_loss = (value - returns).pow(2).mean();
        let policy_loss = -(policy * batch.actions).sum_dim_intlist(&[1], true).mean();
        let entropy_loss = -(policy * policy.log_softmax(-1)).sum_dim_intlist(&[1], true).mean();
        let loss = value_loss + policy_loss - ENTROPY_WEIGHT * entropy_loss;
        self.optimizer.zero_grad();
        loss.backward();
        self.optimizer.step();
        let value_loss = value_loss.double_value(&[]);
        let policy_loss = policy_loss.double_value(&[]);
        (value_loss, policy_loss)
    }

    fn act(&self, state: &Tensor) -> (usize, f64) {
        let (policy, value) = self.function_approximator.forward(state);
        let action_probs = policy.double_value(&[]);
        let action = sample_categorical(&action_probs);
        let log_prob = policy.log_softmax(-1).gather(-1, &action.unsqueeze(-1)).squeeze(-1).double_value(&[]);
        (action, log_prob - action_probs[action].log())
    }
}

fn sample_categorical(probs: &Tensor) -> usize {
    let dist = tch::distributions::Categorical::new(probs);
    dist.sample(&[]).unwrap().into()
}


struct Environment {
    lob: LimitOrderBook,
    inventory: f64,
    max_inventory: f64,
    reward_fn: fn(f64, f64) -> f64,
}

impl Environment {
    fn new(lob: LimitOrderBook, inventory: f64, max_inventory: f64, reward_fn: fn(f64, f64) -> f64) -> Environment {
        Environment {
            lob,
            inventory,
            max_inventory,
            reward_fn,
        }
    }

    fn step(&mut self, action: Action) -> (Tensor, f64, bool) {
        let mut done = false;
        let mut reward = 0.0;
        match action {
            Action::NoAction => {},
            Action::PlaceLimitOrder(order) => {
                self.lob.place_limit_order(order);
            },
            Action::CancelLimitOrder(order_id) => {
                self.lob.cancel_limit_order(order_id);
            },
            Action::ModifyLimitOrder(order_id, order) => {
                self.lob.modify_limit_order(order_id, order);
            },
            Action::MarketOrder(size) => {
                let (filled, price) = self.lob.execute_market_order(size, self.inventory > 0.0);
                self.inventory += filled;
                reward = (self.reward_fn)(filled, price);
                if self.inventory >= self.max_inventory || self.inventory <= 0.0 {
                    done = true;
                }
            },
        }
        let state = self.get_state();
        (state, reward, done)
    }

    fn get_state(&self) -> Tensor {
        let mut state = Tensor::zeros(&[8, 30]);
        for i in 0..15 {
            let bid_price = self.lob.bid_price(i);
            let ask_price = self.lob.ask_price(i);
            let bid_notional = self.lob.bid_notional(i);
            let ask_notional = self.lob.ask_notional(i);
            state.i((0, i)).fill_(bid_price);
            state.i((0, i + 15)).fill_(ask_price);
            state.i((1, i)).fill_(bid_notional);
            state.i((1, i + 15)).fill_(ask_notional);
        }
        state.i((2, 0)).fill_(self.inventory);

        todo!("check code below");

        state.i((3, 0)).fill_(self.lob.spread());
        state.i((4, 0)).fill_(self.lob.price_momentum());
        state.i((5, 0)).fill_(self.lob.trade_flow_imbalance());
        state.i((6, 0)).fill_(self.lob.order_flow_imbalance());
        state.i((7, 0)).fill_(self.lob.order_progress());
        state
        
    }

}


fn train_a2c(env: &mut Environment, a2c: &mut A2C, num_episodes: usize, max_steps: usize, gamma: f64) {
    let mut episode_rewards = Vec::with_capacity(num_episodes);
    let mut episode_lengths = Vec::with_capacity(num_episodes);
    let mut value_losses = Vec::with_capacity(num_episodes * max_steps);
    let mut policy_losses = Vec::with_capacity(num_episodes * max_steps);
    let mut rng = rand::thread_rng();
    for episode in 0..num_episodes {
        let mut state = env.get_state();
        let mut done = false;
        let mut episode_reward = 0.0;
        let mut episode_length = 0;
        let mut batch = Batch::new();
        while !done && episode_length < max_steps {
            let (action, log_prob) = a2c.act(&state);
            let (next_state, reward, done) = env.step(action);
            episode_reward += reward;
            episode_length += 1;
            batch.add(state, action, reward, log_prob);
            state = next_state;
        }
        let (last_value, _) = a2c.function_approximator.forward(&state);
        let returns = batch.compute_returns(last_value, gamma);
        let advantages = batch.compute_advantages(last_value, gamma);
        let (value_loss, policy_loss) = a2c.update(&batch);
        episode_rewards.push(episode_reward);
        episode_lengths.push(episode_length);
        value_losses.extend(vec![value_loss; episode_length]);
        policy_losses.extend(vec![policy_loss; episode_length]);
        if episode % 10 == 0 {
            println!("Episode {} - Reward: {:.2} - Length: {} - Value Loss: {:.4} - Policy Loss: {:.4}", episode, episode_reward, episode_length, value_loss, policy_loss);
        }
    }
    println!("Average reward: {:.2}", episode_rewards.iter().sum::<f64>() / episode_rewards.len() as f64);
    println!("Average length: {:.2}", episode_lengths.iter().sum::<usize>() / episode_lengths.len());
    println!("Average value loss: {:.4}", value_losses.iter().sum::<f64>() / value_losses.len() as f64);
    println!("Average policy loss: {:.4}", policy_losses.iter().sum::<f64>() / policy_losses.len() as f64);

    // save model
    let mut vs = nn::VarStore::new(tch::Device::Cpu);
    vs.copy(&a2c.function_approximator.shared_layer, "shared_layer", true).unwrap();
    vs.copy(&a2c.function_approximator.policy_layer, "policy_layer", true).unwrap();
    vs.copy(&a2c.function_approximator.value_layer, "value_layer", true).unwrap();
    vs.save("model.pt").unwrap();

    // load model
    let mut vs = nn::VarStore::new(tch::Device::Cpu);
    vs.load("model.pt").unwrap();
    let function_approximator = FunctionApproximator::new(&vs.root());

    // test model
    let mut env = Environment::new(LimitOrderBook::new(), 0.0, 100.0, calculate_trade_completion_reward);
    let mut state = env.get_state();
    let mut done = false;
    let mut episode_reward = 0.0;
    let mut episode_length = 0;
    while !done && episode_length < 1000 {
        let (action, _) = function_approximator.act(&state);
        let (next_state, reward, done) = env.step(action);
        episode_reward += reward;
        episode_length += 1;
        state = next_state;
    }   
    println!("Test reward: {:.2} - Test length: {}", episode_reward, episode_length);
    
}
pub struct RLModel {
    pub learning_rate: f64,
    vs: VarStore,
    model: Sequential,
    optimizer: Optimizer,


} 

impl RLModel {


    pub fn new() -> Self {
        let vs = nn::VarStore::new(tch::Device::Cpu);
        let learning_rate = 1e-3;

        let model = Self::model_builder(&vs.root());
        let optimizer = nn::Adam::default().build(&vs, learning_rate).unwrap();

        // define actions space which is an output from network

        // define enviroment as a series of tensors (like LOB levels) as an input to network
        // window(history) w=100 of enviroment state spaces

        RLModel {
            learning_rate,
            vs,
            model,
            optimizer
        }
    }


    pub fn model_builder(p: &nn::Path) -> nn::Sequential { //, input_shape: &[i64], nact: i64) -> nn::Sequential {

        // input_shape = env.observation_space(), nact = env.action_space()
        //let nin = input_shape.iter().product::<i64>();
        //nn::seq()
        //    .add(nn::linear(p / "lin1", nin, 32, Default::default()))
        //    .add_fn(|xs| xs.tanh())
        //    .add(nn::linear(p / "lin2", 32, nact, Default::default()));

        // Number of windows (past history levels updates) is a parameter of the model
         
        // Observation space consist of:
        //  I. Windows (past historical views - default 100) of enviroment state space:
        //      1. LOB levels 40 wheare each level is price and quantity so 80 numbers
        //      2. LOB imbalances for each level so 20 imabalces value between (-1,1)
        //      3. Custom RSI 3 1, 5, 30 minutes so vector of 3
        //      4. Spread between best bid and ask
        //      5. Log change between mid point at t and t-1
        //      6. Reward from the enviroment ? - not sure if it should be here or not
        //  II. Agent state space:
        //      1. Current position
        //      2. Net Inventory Ratio ? - not sure if it should be here or not
        //      3. Realized PnL
        //      4. UnRealized PnL
        //      5. Open Order distance to midpoint (2 numbers for bid and ask)
        //      6. Order Completion ratio ?
        //  III. Agent action space:
        //      1. One hot vector over of agent action space
        //      2. Action bid and ask size

        // Agent action space (all available actions):
        

        nn::seq()
            .add( nn::linear(p / "observation_layer", 1, 7, Default::default()) )
            //.add( nn::batch_norm1d(p / "batch_norm1", 7, Default::default()) )
            .add_fn(|xs| xs.relu())
            .add( nn::linear(p / "action_layer", 7, 2, Default::default()) )
            //.add( nn::batch_norm1d(p / "batch_norm1", 7, Default::default()) ) - here too ?
            .add_fn(|xs| xs.softmax(1, Float))
    }


    pub fn train(&self) {
        tch::manual_seed(0);

        // do action (that will send some orders to IB)
        // wait for response from IB


        // A2C algorithm gives better results for this? but try PPO too
    }


    pub fn calculate_trade_completion_reward(&self, realized_pnl: f64) {

        // Where MULTIPLIER is a constant used for the multiplier and THRESHOLD is a constant used for the threshold.
        // In our experiment, we set MULTIPLIER to 2 and THRESHOLD to the market order transaction fee.
        // If the realized PnL is in between the thresholds, the realized PnL in percentage terms is the reward

        const THRESHOLD: f64 = 0.001;
        const MULTIPLIER: f64 = 2;

        if realized_pnl >= MULTIPLIER * THRESHOLD {
            return 1.0;
        } else if realized_pnl <= -THRESHOLD {
            return -1.0;
        }
        return realized_pnl;
    }

    pub fn lbo_event(msg: Command) {

        match msg {
            Command::IntervalTick => todo!(),
            Command::DoneWaitingForSecondFill => todo!(),
            Command::OrderInfo(_) => todo!(),
            Command::OrderFilled(_) => todo!(),
            Command::BestBook(_) => todo!(),
            Command::BidsAsks(_, _) => todo!(),
            Command::PositionBalance(_) => todo!(),
            Command::IntervalTick => todo!(),      
            Command::CommunicationError => todo!(),      
        }

    }

}

/*

Google AI code:

use tch::{nn, Optimizer};
use tch::nn::ReLU;

struct MarketMakingEnv {
    price: f64,
    volume: f64,
}

impl MarketMakingEnv {
    fn new() -> Self {
        Self { price: 100.0, volume: 100.0 }
    }

    fn step(&mut self, action: i32) -> (f64, f64, bool) {
        let order_size = match action {
            1 => -10.0,
            2 => 10.0,
            _ => 0.0,
        };

        self.price += order_size / self.volume;
        self.volume -= order_size;

        (self.price, self.volume, self.price > 100.0)
    }
}

struct Agent {
    policy: nn::Module,
    optimizer: Optimizer,
}

impl Agent {
    fn new(policy: nn::Module) -> Self {
        let optimizer = Optimizer::adam(policy.parameters());
        Self { policy, optimizer }
    }

    fn select_action(&mut self, obs: &tch::Tensor) -> tch::Tensor {
        self.policy(obs).argmax(-1)
    }

    fn update(&mut self, obs: &tch::Tensor, action: &tch::Tensor, reward: &tch::Tensor, next_obs: &tch::Tensor, done: &tch::Tensor) {
        self.optimizer.zero_grad();
        let loss = self.policy.loss(obs, action, reward, next_obs, done);
        loss.backward();
        self.optimizer.step();
    }
}

fn main() {
    let mut env = MarketMakingEnv::new();
    let mut agent = Agent::new(nn::Linear(1, 2));

    for _ in 0..1000 {
        let obs = tch::Tensor([env.price]);
        let action = agent.select_action(&obs);
        let reward, next_obs, done = env.step(action.item().unwrap());
        agent.update(&obs, &action, &reward, &next_obs, &done);
    }

    let mut total_profit = 0.0;
    while !env.is_finished() {
        let obs = tch::Tensor([env.price]);
        let action = agent.select_action(&obs);
        let reward, next_obs, done = env.step(action.item().unwrap());
        total_profit += reward;
    }

    println!("Total profit: {}", total_profit);
}

##########################################################

use tch::{nn, nn::Module, nn::OptimizerConfig, Tensor};

#[derive(Debug)]
struct Policy {
    linear: nn::Linear,
}

impl Policy {
    fn new(vs: &nn::Path) -> Policy {
        let linear = nn::linear(vs, 4, 2, Default::default());
        Policy { linear }
    }
}

impl nn::Module for Policy {
    fn forward(&self, xs: &Tensor) -> Tensor {
        xs.apply(&self.linear).log_softmax(-1, tch::Kind::Float)
    }
}

fn main() {
    let vs = nn::VarStore::new(tch::Device::Cpu);
    let mut policy = Policy::new(&vs.root());
    let mut opt = nn::Adam::default().build(&vs, 1e-2).unwrap();

    // Training loop here...
}


*/

pub fn input_normalization(data: &Vec<Decimal>) -> Vec<Decimal> {

    // normalize input data to be between 0 and 1
    // use min max normalization
    // https://en.wikipedia.org/wiki/Feature_scaling#Rescaling_(min-max_normalization)

    let min = data.iter().min().unwrap();
    let max = data.iter().max().unwrap();

    let normalized_data = data.iter().map(|x| (x - min) / (max - min)).collect::<Vec<_>>();
    normalized_data
}

pub fn input_standarization_unbiased(data: &Vec<f64>) -> Vec<f64> {
    
    // calculate z-score of input data
    // https://en.wikipedia.org/wiki/Feature_scaling#Standardization_(Z-score_Normalization)
    let unbiased_len = (data.len() - 1) as f64;

    let mean = data.iter().sum::<f64>() / data.len() as f64;
    // same unbiased standard deviation as pytroch
    let std = (data.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / unbiased_len).sqrt();

    let standarized_data = data.iter().map(|x| (x - mean) / std).collect::<Vec<_>>();

    standarized_data
}

pub fn input_z_score(data: &Tensor) -> Tensor {
    
    // calculate z-score of input data
    // https://en.wikipedia.org/wiki/Feature_scaling#Standardization_(Z-score_Normalization)
    
    let mean = data.mean(Float);
    let std = data.std(true);
    
    let standarized_data = (data - mean) / std;
    
    standarized_data
}

pub fn input_log_returns(data: &Vec<f64>) -> Vec<f64> {

    // calculate log returns of input data
    // https://en.wikipedia.org/wiki/Logarithmic_return

    let log_returns = data.iter().map(|x| x.ln()).collect::<Vec<_>>();
    log_returns
}




#[cfg(test)]

mod tests {
    use super::*;
    use tch::Tensor;
    use rust_decimal_macros::dec;

    #[test]
    fn test_input_normalization() {
        let data = vec![dec!(1.0), dec!(2.0), dec!(3.0), dec!(4.0), dec!(5.0)];
        let normalized_data = input_normalization(&data);
        assert_eq!(normalized_data, vec![dec!(0.0), dec!(0.25), dec!(0.5), dec!(0.75), dec!(1.0)]);
    }

    #[test]
    fn test_input_standarization_unbiased() {
        let data = vec![1.0, 2.0, 3.0, 4.0, 5.0];
        let standarized_data = input_standarization_unbiased(&data);
        assert_eq!(standarized_data, vec![-1.2649110640673518, -0.6324555320336759, 0.0, 0.6324555320336759, 1.2649110640673518]);
    }
    

    #[test]
    fn test_input_z_score() {
        let data = Tensor::from_slice(&[1.0, 2.0, 3.0, 4.0, 5.0]);
        let standarized_data = input_z_score(&data);
        assert_eq!(standarized_data, Tensor::from_slice(&[-1.2649110640673518, -0.6324555320336759, 0.0, 0.6324555320336759, 1.2649110640673518]));
    }

    #[test]
    fn test_input_log_returns() {
        let data = vec![1.0, 2.0, 3.0, 4.0, 5.0];
        let log_returns = input_log_returns(&data);
        assert_eq!(log_returns, vec![0.0, 0.6931471805599453, 1.0986122886681098, 1.3862943611198906, 1.6094379124341003]);
    }
}