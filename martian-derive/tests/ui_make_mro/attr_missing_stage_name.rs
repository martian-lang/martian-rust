use martian_derive::make_mro;

trait MartianMain {}

struct MyStage;

#[make_mro(mem_gb = 2)]
impl MartianMain for MyStage {}

fn main() {}
