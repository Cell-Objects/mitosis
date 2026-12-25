pub const SQLITE_NOMEM: i32 = 7;
pub const SQLITE_INTERRUPT: i32 = 9;
pub const SQLITE_IOERR: i32 = 10;
pub const SQLITE_FULL: i32 = 13;

pub fn poisons_actor(result_code: i32, started_in_transaction: bool, now_autocommit: bool) -> bool {
    let primary = result_code & 0xff;
    started_in_transaction
        && now_autocommit
        && matches!(
            primary,
            SQLITE_FULL | SQLITE_IOERR | SQLITE_NOMEM | SQLITE_INTERRUPT
        )
}
