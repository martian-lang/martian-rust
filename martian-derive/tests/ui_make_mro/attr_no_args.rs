use martian_derive::make_mro;

trait MartianStage {}

struct MyStage;

#[make_mro]
impl MartianStage for MyStage {}

fn main() {}
