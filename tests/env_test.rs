//! The API key from the environment. A file of its own, because the environment belongs to the whole test process.

use metarpc_tradelocker::TradeLockerAccount;

#[test]
fn the_key_comes_from_the_argument_then_the_environment_then_trial() {
    std::env::set_var("MRPC_API_KEY", " ");
    assert_eq!(TradeLockerAccount::new("  ").unwrap().api_key(), "TRIAL");
    assert_eq!(TradeLockerAccount::from_env().unwrap().api_key(), "TRIAL");
    std::env::set_var("MRPC_API_KEY", "from-env");
    assert_eq!(
        TradeLockerAccount::from_env().unwrap().api_key(),
        "from-env"
    );
    assert_eq!(TradeLockerAccount::new("").unwrap().api_key(), "from-env");
    assert_eq!(TradeLockerAccount::new("mine").unwrap().api_key(), "mine");
    std::env::remove_var("MRPC_API_KEY");
    assert_eq!(TradeLockerAccount::from_env().unwrap().api_key(), "TRIAL");
}
