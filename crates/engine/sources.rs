use cellobjects_engine_wire::conn::bounded_error as error;
use cellobjects_engine_wire::conn::Conn;
use cellobjects_engine_wire::conn::EngineSide;
use cellobjects_engine_wire::conn::Owner;
use cellobjects_engine_wire::v1;
use cellobjects_engine_wire::v1::module::Source;

const MAX_SOURCES: usize = 512 * 1024 * 1024;

pub async fn collect(
    conn: &Conn<EngineSide>,
    owner: &Owner,
    mut load: v1::LoadGeneration,
) -> Result<v1::LoadGeneration, v1::Error> {
    let mut left = MAX_SOURCES;
    for worker in &mut load.workers {
        let script = worker.script_name.clone();
        if worker.src_stream != 0 {
            let bytes = read(conn, owner, worker.src_stream, &mut left).await?;
            worker.src = text(&script, bytes)?;
        }
        for module in &mut worker.modules {
            let Some(Source::Stream(stream)) = &module.source else {
                continue;
            };
            let kind = stream.kind();
            let bytes = read(conn, owner, stream.stream, &mut left).await?;
            module.source = Some(match kind {
                v1::ModuleKind::Text => Source::Text(text(&module.name, bytes)?),
                v1::ModuleKind::EsModule => Source::EsModule(text(&module.name, bytes)?),
                v1::ModuleKind::Wasm => Source::Wasm(bytes.into()),
                v1::ModuleKind::Unspecified => {
                    return Err(invalid(&format!("module {} has no kind", module.name)))
                }
            });
        }
    }
    Ok(load)
}

async fn read(
    conn: &Conn<EngineSide>,
    owner: &Owner,
    handle: u64,
    left: &mut usize,
) -> Result<Vec<u8>, v1::Error> {
    let mut stream = conn
        .claim(handle, owner)
        .ok_or_else(|| invalid("a source names a stream that is not open"))?;
    let mut bytes = Vec::new();
    loop {
        match stream.next().await {
            Ok(Some(chunk)) => {
                *left = left
                    .checked_sub(chunk.data.len())
                    .ok_or_else(|| invalid("the generation's sources are too large"))?;
                bytes.extend_from_slice(&chunk.data);
            }
            Ok(None) => return Ok(bytes),
            Err(failure) => return Err(invalid(&format!("a source did not arrive: {failure}"))),
        }
    }
}

fn text(name: &str, bytes: Vec<u8>) -> Result<String, v1::Error> {
    String::from_utf8(bytes).map_err(|_| invalid(&format!("{name} is not UTF-8")))
}

fn invalid(message: &str) -> v1::Error {
    error(v1::ErrorKind::InvalidArgument, message)
}
