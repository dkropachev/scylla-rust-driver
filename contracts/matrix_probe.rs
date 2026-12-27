// Exercise the ordinary production entry. Read back its mapping in this process.
fn check_serial() {
    use scylla::frame::types::Consistency;
    use std::fs::{self, File};
    use std::os::unix::fs::{FileExt, MetadataExt};

    let classify = std::hint::black_box(Consistency::is_serial as fn(&Consistency) -> bool);
    for tag in 0..=10 {
        let level = Consistency::try_from(tag).unwrap();
        assert_eq!(classify(&level), matches!(tag, 8 | 9));
    }
    let entry = classify as usize;
    let inode = fs::metadata("/proc/self/exe").unwrap().ino();
    for line in fs::read_to_string("/proc/self/maps").unwrap().lines() {
        let fields: Vec<_> = line.split_whitespace().collect();
        let (first, last) = fields[0].split_once('-').unwrap();
        let hex = |s| usize::from_str_radix(s, 16).unwrap();
        if (hex(first)..hex(last)).contains(&entry) {
            assert_eq!(fields[1], "r-xp");
            assert_eq!(fields[4].parse::<u64>().unwrap(), inode);
            let offset = hex(fields[2]) + entry - hex(first);
            let mut code = [0u8; TAG_BYTES];
            assert!(entry + code.len() <= hex(last));
            File::open("/proc/self/mem")
                .unwrap()
                .read_exact_at(&mut code, entry as u64)
                .unwrap();
            let bytes = code.iter().map(|b| format!("{b:02x}")).collect::<String>();
            println!("serial {offset} {bytes}");
            return;
        }
    }
    panic!("unmapped serial entry");
}
