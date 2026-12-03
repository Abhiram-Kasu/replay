use std::{
    env,
    error::Error,
    fs::{self, File, OpenOptions},
    num::NonZero,
    path::PathBuf,
};

use replay::{
    LimitOrder, OrderBook, Side, Trade,
    observe::{BufferedFileObserver, ConsoleLogger, MemoryMappedFileObserver, MultiObserver},
};

fn main() -> Result<(), Box<dyn Error>> {
    let mut args = env::args_os().skip(1);
    let output_dir = args
        .next()
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));
    if args.next().is_some() {
        return Err("usage: replay [output-directory]".into());
    }
    fs::create_dir_all(&output_dir)?;
    let buffered_path = output_dir.join("buffered_writer.log");
    let mmap_path = output_dir.join("mmap_file_log.log");
    let buffered = BufferedFileObserver::new(File::create(&buffered_path)?);
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(&mmap_path)?;
    let mmap = MemoryMappedFileObserver::new(file, 64)?;
    let mut book = OrderBook::new_with_observer(MultiObserver::new([
        Box::new(ConsoleLogger::new()),
        Box::new(buffered),
        Box::new(mmap),
    ]));
    let price = NonZero::new(101).unwrap();
    for (id, quantity) in [(1, 5), (2, 3)] {
        book.submit(LimitOrder {
            id,
            side: Side::Sell,
            price,
            quantity,
        })?;
    }
    let trades = book.submit(LimitOrder {
        id: 3,
        side: Side::Buy,
        price,
        quantity: 6,
    })?;
    assert_eq!(
        trades,
        vec![
            Trade {
                maker_id: 1,
                taker_id: 3,
                price,
                quantity: 5
            },
            Trade {
                maker_id: 2,
                taker_id: 3,
                price,
                quantity: 1
            },
        ]
    );
    assert_eq!(book.best_ask().unwrap().quantity, 2);
    assert_eq!(book.cancel(2)?.quantity, 2);
    assert_eq!(book.resting_order_count(), 0);
    book.finish()?;
    let bytes = fs::read(&buffered_path)?;
    assert_eq!(bytes, fs::read(&mmap_path)?);
    assert_eq!(bytes.len(), 303);
    println!("Verified: FIFO fills [1:5, 2:1], cancelled 2 lots, final book empty.");
    println!(
        "Both binary logs match: 6 events, {} bytes in {}",
        bytes.len(),
        output_dir.display()
    );
    Ok(())
}
