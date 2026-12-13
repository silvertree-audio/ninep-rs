use ninep_wire::Qid;
use ninep_wire::Reply;
use ninep_wire::Request;
use ninep_wire::Stat;

// Manual5/stat: inner count, type/dev/Qid/mode/times/length, then four strings.
// These bytes are independent of every production encoder.
pub const FILE_STAT: &str = "3300 0102 03040506 87 08090a0b 0c0d0e0f10111213 \
    14151617 18191a1b 1c1d1e1f 2021222324252627 0200cebb 010075 010067 0000";
pub const DIR_STAT: &str = "3300 0000 00000000 80 01020304 05060708090a0b0c \
    ff010080 00000000 00000000 0000000000000000 010064 010075 010067 01006d";
const QID: &str = "87 08090a0b 0c0d0e0f10111213";
const DIR_QID: &str = "80 01020304 05060708090a0b0c";

pub fn bytes(text: &str) -> Vec<u8> {
    let compact: String = text.chars().filter(|c| !c.is_whitespace()).collect();
    assert_eq!(compact.len() % 2, 0);
    (0..compact.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&compact[at..at + 2], 16).unwrap())
        .collect()
}

pub fn qid() -> Qid {
    Qid {
        kind: 0x87,
        version: 0x0b0a_0908,
        path: 0x1312_1110_0f0e_0d0c,
    }
}

pub fn file_stat() -> Stat {
    Stat {
        kind: 0x0201,
        dev: 0x0605_0403,
        qid: qid(),
        mode: 0x1716_1514,
        atime: 0x1b1a_1918,
        mtime: 0x1f1e_1d1c,
        length: 0x2726_2524_2322_2120,
        name: "λ".into(),
        uid: "u".into(),
        gid: "g".into(),
        muid: "".into(),
    }
}

pub fn directory_stat() -> Stat {
    Stat {
        kind: 0,
        dev: 0,
        qid: Qid {
            kind: 0x80,
            version: 0x0403_0201,
            path: 0x0c0b_0a09_0807_0605,
        },
        mode: 0x8000_01ff,
        atime: 0,
        mtime: 0,
        length: 0,
        name: "d".into(),
        uid: "u".into(),
        gid: "g".into(),
        muid: "m".into(),
    }
}

pub fn requests() -> Vec<(Request, Vec<u8>)> {
    let fid = 0x0403_0201;
    let offset = 0x0807_0605_0403_0201;
    vec![
        (
            Request::Version {
                msize: 8192,
                version: "9P2000".into(),
            },
            bytes("13000000 64 1122 00200000 0600395032303030"),
        ),
        (
            Request::Auth {
                afid: fid,
                uname: "λ".into(),
                aname: "/".into(),
            },
            bytes("12000000 66 1122 01020304 0200cebb 01002f"),
        ),
        (
            Request::Attach {
                fid,
                afid: u32::MAX,
                uname: "λ".into(),
                aname: "/".into(),
            },
            bytes("16000000 68 1122 01020304 ffffffff 0200cebb 01002f"),
        ),
        (
            Request::Flush { oldtag: 0x4433 },
            bytes("09000000 6c 1122 3344"),
        ),
        (
            Request::Walk {
                fid,
                newfid: 0x0807_0605,
                names: vec!["λ".into(), "x".into()],
            },
            bytes("18000000 6e 1122 01020304 05060708 0200 0200cebb 010078"),
        ),
        (
            Request::Open { fid, mode: 0xff },
            bytes("0c000000 70 1122 01020304 ff"),
        ),
        (
            Request::Create {
                fid,
                name: "λ".into(),
                perm: 0xa4a3_a2a1,
                mode: 0xff,
            },
            bytes("14000000 72 1122 01020304 0200cebb a1a2a3a4 ff"),
        ),
        (
            Request::Read {
                fid,
                offset,
                count: u32::MAX,
            },
            bytes("17000000 74 1122 01020304 0102030405060708 ffffffff"),
        ),
        (
            Request::Write {
                fid,
                offset,
                data: vec![0, 255, 128],
            },
            bytes("1a000000 76 1122 01020304 0102030405060708 03000000 00ff80"),
        ),
        (Request::Clunk { fid }, bytes("0b000000 78 1122 01020304")),
        (Request::Remove { fid }, bytes("0b000000 7a 1122 01020304")),
        (Request::Stat { fid }, bytes("0b000000 7c 1122 01020304")),
        (
            Request::Wstat {
                fid,
                stat: file_stat(),
            },
            bytes(&format!("42000000 7e 1122 01020304 3500 {FILE_STAT}")),
        ),
    ]
}

pub fn replies() -> Vec<(Reply, Vec<u8>)> {
    vec![
        (
            Reply::Version {
                msize: 8192,
                version: "9P2000".into(),
            },
            bytes("13000000 65 1122 00200000 0600395032303030"),
        ),
        (
            Reply::Auth { aqid: qid() },
            bytes(&format!("14000000 67 1122 {QID}")),
        ),
        (
            Reply::Attach { qid: qid() },
            bytes(&format!("14000000 69 1122 {QID}")),
        ),
        (
            Reply::Error { ename: "λ".into() },
            bytes("0b000000 6b 1122 0200cebb"),
        ),
        (Reply::Flush, bytes("07000000 6d 1122")),
        (
            Reply::Walk {
                qids: vec![qid(), directory_stat().qid],
            },
            bytes(&format!("23000000 6f 1122 0200 {QID} {DIR_QID}")),
        ),
        (
            Reply::Open {
                qid: qid(),
                iounit: 0x1716_1514,
            },
            bytes(&format!("18000000 71 1122 {QID} 14151617")),
        ),
        (
            Reply::Create {
                qid: qid(),
                iounit: 0x1716_1514,
            },
            bytes(&format!("18000000 73 1122 {QID} 14151617")),
        ),
        (
            Reply::Read {
                data: vec![0, 255, 128],
            },
            bytes("0e000000 75 1122 03000000 00ff80"),
        ),
        (
            Reply::Write { count: u32::MAX },
            bytes("0b000000 77 1122 ffffffff"),
        ),
        (Reply::Clunk, bytes("07000000 79 1122")),
        (Reply::Remove, bytes("07000000 7b 1122")),
        (
            Reply::Stat { stat: file_stat() },
            bytes(&format!("3e000000 7d 1122 3500 {FILE_STAT}")),
        ),
        (Reply::Wstat, bytes("07000000 7f 1122")),
    ]
}
