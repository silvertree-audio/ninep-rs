mod replay_lifecycle {
    pub mod driver;
}
use replay_lifecycle::driver::Driver;
use std::io::BufRead;
fn main() {
    let mut driver = Driver::new();
    println!("{}", driver.setup_json());
    for line in std::io::stdin().lock().lines() {
        let line = line.unwrap();
        let fields = line.split_whitespace().collect::<Vec<_>>();
        assert_eq!(fields.len(), 3, "action generation count");
        let observed = driver.step(
            fields[0],
            fields[1].parse().unwrap(),
            fields[2].parse().unwrap(),
        );
        println!("{}", observed.raw);
    }
    println!("{}", driver.finish().raw);
}
