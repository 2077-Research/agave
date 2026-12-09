//! Signed stall observations for one explicitly registered primary epoch and WAN committee.
use {
    anyhow::{Context, Result, ensure},
    blst::{
        BLST_ERROR,
        min_pk::{PublicKey, SecretKey, Signature},
    },
    solana_sha256_hasher::hash,
    std::{
        fmt::Write as _,
        fs::{self, File, OpenOptions},
        io::{Read, Write},
        path::{Path, PathBuf},
        sync::{Arc, Mutex, mpsc},
        time::{Duration, Instant},
    },
};

const DST: &[u8] = b"COLLISION_STALL_BLS12381G2_XMD:SHA-256_SSWU_RO_V1";
const MAGIC: &[u8] = b"COLLISION/RECOVERY/1\0";
pub const ENTER: u8 = 1;
pub const SUCCESSOR: u8 = 2;

pub fn boundary(height: u64, hash: &[u8]) -> [u8; 40] {
    let mut b = [0; 40];
    b[..8].copy_from_slice(&height.to_be_bytes());
    b[8..].copy_from_slice(hash);
    b
}

pub struct Effect<'a> {
    pub kind: u8,
    pub head: [u8; 40],
    pub data: &'a [u8],
}

/// Keeps existing encodings for ordinary checkpoints.
pub fn wrap(normal: &[u8], kind: u8, head: &[u8; 40], data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(MAGIC.len() + 49 + normal.len() + data.len());
    out.extend(MAGIC);
    out.push(kind);
    out.extend(head);
    out.extend((normal.len() as u64).to_be_bytes());
    out.extend(normal);
    out.extend(data);
    out
}
pub fn split(raw: &[u8]) -> Result<(&[u8], Option<Effect<'_>>)> {
    let Some(r) = raw.strip_prefix(MAGIC) else {
        return Ok((raw, None));
    };
    ensure!(
        r.len() >= 49 && matches!(r[0], ENTER | SUCCESSOR),
        "invalid recovery effect"
    );
    let n = usize::try_from(u64::from_be_bytes(r[41..49].try_into()?))?;
    let (normal, data) = r[49..]
        .split_at_checked(n)
        .context("truncated recovery effect")?;
    Ok((
        normal,
        Some(Effect {
            kind: r[0],
            head: r[1..41].try_into()?,
            data,
        }),
    ))
}

fn hex(data: &[u8]) -> String {
    let mut s = String::new();
    for b in data {
        write!(s, "{b:02x}").unwrap()
    }
    s
}
fn random() -> Result<[u8; 32]> {
    let mut x = [0; 32];
    File::open("/dev/urandom")?.read_exact(&mut x)?;
    Ok(x)
}
fn publish(path: &Path, bytes: &[u8]) -> Result<()> {
    use std::os::unix::fs::PermissionsExt as _;

    let dir = path.parent().context("missing ballot directory")?;
    // Concurrent deliveries can carry the same deterministic observation.
    let mut file = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o666))
        .tempfile_in(dir)?;
    file.write_all(bytes)?;
    file.as_file().sync_all()?;
    file.persist(path)?;
    File::open(dir)?.sync_all()?;
    Ok(())
}

/// Generates a new local registration and a separate key file for each voter.
pub fn setup(dir: &Path, weights: &[u64]) -> Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    ensure!(
        !weights.is_empty() && weights.len() <= u16::MAX as usize && !weights.contains(&0),
        "invalid weights"
    );
    fs::create_dir(dir)?;
    fs::create_dir(dir.join("ballots"))?;
    let mut public = random()?.to_vec();
    for (i, w) in weights.iter().enumerate() {
        let sk = SecretKey::key_gen(&random()?, &[])
            .map_err(|_| anyhow::anyhow!("key generation failed"))?;
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(dir.join(format!("voter-{i}.key")))?;
        f.write_all(&sk.to_bytes())?;
        public.extend(w.to_be_bytes());
        public.extend(sk.sk_to_pk().to_bytes());
    }
    publish(&dir.join("committee"), &public)
}
pub struct Committee {
    pub(super) id: [u8; 32],
    domain: [u8; 32],
    members: Vec<(u64, PublicKey)>,
    total: u128,
}
impl Committee {
    pub fn open(dir: &Path) -> Result<Self> {
        let bytes = fs::read(dir.join("committee"))?;
        ensure!(
            bytes.len() >= 88 && (bytes.len() - 32) % 56 == 0,
            "invalid committee"
        );
        let mut members = Vec::new();
        let mut total = 0;
        for x in bytes[32..].chunks_exact(56) {
            let w = u64::from_be_bytes(x[..8].try_into()?);
            let pk = PublicKey::key_validate(&x[8..])
                .map_err(|_| anyhow::anyhow!("invalid public key"))?;
            ensure!(
                w > 0 && !members.iter().any(|(_, k)| k == &pk),
                "invalid committee member"
            );
            total += u128::from(w);
            members.push((w, pk));
        }
        Ok(Self {
            id: hash(&bytes).to_bytes(),
            domain: bytes[..32].try_into()?,
            members,
            total,
        })
    }
    pub fn verify(&self, head: &[u8; 40], cert: &[u8]) -> Result<()> {
        ensure!(
            cert.len() % 98 == 0 && cert.len() / 98 <= self.members.len(),
            "invalid stall certificate length"
        );
        let mut previous = None;
        let mut weight = 0;
        for entry in cert.chunks_exact(98) {
            let id = u16::from_be_bytes(entry[..2].try_into()?) as usize;
            ensure!(
                previous.is_none_or(|last| last < id),
                "duplicate or unordered stall signer"
            );
            previous = Some(id);
            let (w, pk) = self.members.get(id).context("unknown stall signer")?;
            let sig = Signature::from_bytes(&entry[2..])
                .map_err(|_| anyhow::anyhow!("invalid stall signature"))?;
            ensure!(
                sig.verify(true, head, DST, &self.domain, pk, false) == BLST_ERROR::BLST_SUCCESS,
                "incorrect stall observation"
            );
            weight += u128::from(*w);
        }
        ensure!(3 * weight > 2 * self.total, "insufficient stall weight");
        Ok(())
    }
}
struct Observed {
    position: u64,
    head: [u8; 40],
    since: Instant,
    signed: bool,
    recovery: bool,
}
pub struct Voter {
    pub committee: Committee,
    dir: PathBuf,
    id: usize,
    observed: Arc<Mutex<Option<Observed>>>,
    changed: mpsc::Sender<()>,
}
impl Voter {
    pub fn open(dir: &Path, id: usize, timeout: Duration) -> Result<Self> {
        ensure!(!timeout.is_zero(), "zero stall timeout");
        let committee = Committee::open(dir)?;
        let key = SecretKey::from_bytes(&fs::read(dir.join(format!("voter-{id}.key")))?)
            .map_err(|_| anyhow::anyhow!("invalid voter key"))?;
        ensure!(
            committee
                .members
                .get(id)
                .is_some_and(|(_, pk)| pk == &key.sk_to_pk()),
            "unregistered voter"
        );
        let observed: Arc<Mutex<Option<Observed>>> = Arc::default();
        let (changed, updates) = mpsc::channel();
        let clock = observed.clone();
        let ballots = dir.join("ballots");
        let domain = committee.domain;
        #[cfg(feature = "handover-test")]
        let start = std::env::var_os("AGAVE_TEST_STALL_START").map(PathBuf::from);
        std::thread::Builder::new()
            .name(format!("stall-{id}"))
            .spawn(move || {
                #[cfg(feature = "handover-test")]
                if let Some(start) = start {
                    while !start.try_exists().expect("read fixture stall gate") {
                        if let Err(mpsc::RecvTimeoutError::Disconnected) =
                            updates.recv_timeout(Duration::from_millis(10))
                        {
                            return;
                        }
                    }
                    if let Some(observed) = clock.lock().unwrap().as_mut() {
                        observed.since = Instant::now();
                    }
                    if let Ok(t) = monotonic_ns() {
                        let _ = fs::write(ballots.join("armed.time"), format!("{t}\n"));
                    }
                }
                loop {
                    let countdown = {
                        let mut guard = clock.lock().unwrap();
                        match guard.as_mut() {
                            Some(o) if o.recovery => return,
                            Some(o) if !o.signed && o.since.elapsed() >= timeout => {
                                let sig = key.sign(&o.head, DST, &domain);
                                let path = ballots.join(format!("{}-{id}", hex(&o.head)));
                                if let Err(e) = publish(&path, &sig.to_bytes()) {
                                    eprintln!("cannot publish stall observation: {e:#}");
                                    return;
                                }
                                o.signed = true;
                                if let Ok(t) = monotonic_ns() {
                                    let _ = fs::write(
                                        path.with_extension("time"),
                                        format!("{t} {}\n", o.since.elapsed().as_nanos()),
                                    );
                                }
                                None
                            }
                            Some(o) if !o.signed => Some(timeout.saturating_sub(o.since.elapsed())),
                            _ => None,
                        }
                    };
                    match countdown {
                        Some(wait) => {
                            if let Err(mpsc::RecvTimeoutError::Disconnected) =
                                updates.recv_timeout(wait)
                            {
                                return;
                            }
                        }
                        None => {
                            if updates.recv().is_err() {
                                return;
                            }
                        }
                    }
                }
            })?;
        Ok(Self {
            committee,
            dir: dir.join("ballots"),
            id,
            observed,
            changed,
        })
    }
    /// Called only for an applied, natively finalized WAN position. Neutral commitments preserve the timer.
    pub fn committed(&self, position: u64, head: [u8; 40], recovery: bool) -> Result<()> {
        let mut guard = self.observed.lock().unwrap();
        if let Some(o) = guard.as_mut() {
            if position < o.position || o.recovery {
                return Ok(());
            }
            ensure!(
                position != o.position || (o.head == head && o.recovery == recovery),
                "conflicting hard position"
            );
            if o.head == head && o.recovery == recovery {
                o.position = position;
                return Ok(());
            }
        }
        *guard = Some(Observed {
            position,
            head,
            since: Instant::now(),
            signed: false,
            recovery,
        });
        self.changed.send(()).context("stall timer stopped")?;
        #[cfg(feature = "handover-test")]
        if !recovery
            && std::env::var_os("AGAVE_TEST_PRIVATE_VOTES").is_some()
            && let Ok(t) = monotonic_ns()
        {
            let _ = fs::write(
                self.dir.join(format!("head-{position}.time")),
                format!("{t} {position} {}\n", hex(&head)),
            );
        }
        if recovery {
            if let Ok(t) = monotonic_ns() {
                let _ = fs::write(
                    self.dir.join(format!("authority-{}.time", self.id)),
                    format!("{t} {position} {}\n", hex(&head)),
                );
            }
        }
        Ok(())
    }
    /// The voter publishes only an observation produced by its own elapsed timer.
    pub fn signed_observation(&self) -> Option<Vec<u8>> {
        let head = {
            let guard = self.observed.lock().unwrap();
            let o = guard.as_ref()?;
            if !o.signed || o.recovery {
                return None;
            }
            o.head
        };
        let sig = fs::read(self.dir.join(format!("{}-{}", hex(&head), self.id))).ok()?;
        let mut bytes = Vec::from(head);
        bytes.extend((self.id as u16).to_be_bytes());
        bytes.extend(sig);
        Some(bytes)
    }
    pub fn accept_observation(&self, bytes: &[u8]) -> Result<()> {
        ensure!(bytes.len() == 138, "invalid stall observation length");
        let head: &[u8; 40] = bytes[..40].try_into()?;
        let id = usize::from(u16::from_be_bytes(bytes[40..42].try_into()?));
        ensure!(
            id != self.id
                && self
                    .observed
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|o| !o.recovery && o.head == *head),
            "observation for another boundary"
        );
        let pk = &self.committee.members.get(id).context("unknown voter")?.1;
        let sig = Signature::from_bytes(&bytes[42..])
            .map_err(|_| anyhow::anyhow!("invalid signature"))?;
        ensure!(
            sig.verify(true, head, DST, &self.committee.domain, pk, false)
                == BLST_ERROR::BLST_SUCCESS,
            "invalid stall signature"
        );
        let path = self.dir.join(format!("{}-{id}", hex(head)));
        // The signature is deterministic. Only its signer sends these bytes.
        if !path.exists() {
            publish(&path, &bytes[42..])?
        }
        Ok(())
    }
    pub fn certificate(&self, head: &[u8; 40]) -> Option<Vec<u8>> {
        let guard = self.observed.lock().unwrap();
        let o = guard.as_ref()?;
        if o.head != *head || !o.signed || o.recovery {
            return None;
        }
        let prefix = hex(head);
        let mut cert = Vec::new();
        for i in 0..self.committee.members.len() {
            if let Ok(s) = fs::read(self.dir.join(format!("{prefix}-{i}"))) {
                if s.len() == 96 {
                    let pk = &self.committee.members[i].1;
                    if Signature::from_bytes(&s).is_ok_and(|sig| {
                        sig.verify(true, head, DST, &self.committee.domain, pk, false)
                            == BLST_ERROR::BLST_SUCCESS
                    }) {
                        cert.extend((i as u16).to_be_bytes());
                        cert.extend(s);
                    }
                }
            }
        }
        self.committee.verify(head, &cert).ok().map(|()| cert)
    }
}

/// CLOCK_MONOTONIC is shared by local processes and lets the fault driver correlate observations.
pub fn monotonic_ns() -> Result<u64> {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: points to an initialized, writable timespec for this synchronous call.
    if unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(u64::try_from(ts.tv_sec)? * 1_000_000_000 + u64::try_from(ts.tv_nsec)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn simultaneous_ballot_writes_can_both_finish() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let ballot = dir.path().join("ballot");
        let ready = std::sync::Barrier::new(2);
        let bytes = [7; 96];
        std::thread::scope(|scope| -> Result<()> {
            let other = scope.spawn(|| {
                ready.wait();
                publish(&ballot, &bytes)
            });
            ready.wait();
            let result = publish(&ballot, &bytes);
            other.join().unwrap()?;
            result
        })?;
        assert_eq!(fs::read(ballot)?, bytes);
        Ok(())
    }

    #[test]
    fn stall_at_237_cannot_authorize_takeover_at_300() -> Result<()> {
        let dir = std::env::temp_dir().join(hex(&random()?));
        setup(&dir, &[2, 2, 2, 1])?;
        let committee = Committee::open(&dir)?;
        let timeout = Duration::from_millis(5);
        let old = boundary(237, &[1; 32]);
        let new = boundary(300, &[2; 32]);
        let voters = (0..3)
            .map(|i| Voter::open(&dir, i, timeout))
            .collect::<Result<Vec<_>>>()?;
        for voter in &voters {
            voter.committed(1, old, false)?;
        }
        assert!(voters[0].certificate(&old).is_none());
        let start = Instant::now();
        let cert = loop {
            if let Some(cert) = voters[0].certificate(&old) {
                break cert;
            }
            ensure!(
                start.elapsed() < Duration::from_secs(2),
                "timer required an extra hard commitment to fire"
            );
            std::thread::sleep(Duration::from_millis(2));
        };
        committee.verify(&old, &cert)?;
        assert!(committee.verify(&new, &cert).is_err());
        assert!(committee.verify(&old, &cert[..196]).is_err());
        let duplicate = [cert[..196].to_vec(), cert[..98].to_vec()].concat();
        assert!(committee.verify(&old, &duplicate).is_err());
        voters[0].committed(3, new, false)?;
        voters[0].committed(2, old, false)?;
        assert!(voters[0].certificate(&old).is_none());
        assert!(voters[0].certificate(&new).is_none());
        voters[0].committed(4, new, true)?;
        std::thread::sleep(timeout);
        voters[0].committed(5, new, true)?;
        assert!(voters[0].certificate(&new).is_none());
        fs::remove_dir_all(dir)?;
        Ok(())
    }
}
