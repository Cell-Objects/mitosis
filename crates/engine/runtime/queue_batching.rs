#[derive(Clone, Copy)]
pub(crate) struct Timing {
    pub producer_ms: u64,
}

const DEFAULT: Timing = Timing { producer_ms: 4 };

pub(crate) fn timing() -> Timing {
    DEFAULT
}
