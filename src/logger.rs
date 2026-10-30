use env_logger::{Builder, Env};

pub fn init_logger() {
    Builder::from_env(Env::default().filter_or("ENV", "info"))
        .try_init()
        .expect("failed to init logger");
}
