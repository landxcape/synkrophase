use crate::protocol::messages::{PeerInfo, Role};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::RwLock;
use std::time::{Duration, Instant};
use uuid::Uuid;

#[derive(Clone)]
pub struct PeerEntry {
    pub info: PeerInfo,
    pub addr: SocketAddr,
    pub last_heartbeat: Instant,
}

pub struct PeerRegistry {
    peers: RwLock<HashMap<Uuid, PeerEntry>>,
}

impl Default for PeerRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl PeerRegistry {
    pub fn new() -> Self {
        Self {
            peers: RwLock::new(HashMap::new()),
        }
    }

    pub fn add(&self, id: Uuid, entry: PeerEntry) {
        let mut peers = self.peers.write().unwrap();
        peers.insert(id, entry);
    }

    pub fn upsert(&self, mut info: PeerInfo, addr: SocketAddr) {
        let mut peers = self.peers.write().unwrap();
        if addr.port() != 0 && !addr.ip().is_unspecified() && info.session_addr.is_none() {
            info.session_addr = Some(addr);
        }
        if let Some(existing) = peers.get_mut(&info.device_id) {
            existing.last_heartbeat = Instant::now();
            if addr.port() != 0 && !addr.ip().is_unspecified() {
                existing.addr = addr;
                existing.info.session_addr = Some(addr);
            } else if let Some(s_addr) = info.session_addr {
                existing.addr = s_addr;
                existing.info.session_addr = Some(s_addr);
            }
            if info.clock_port != 0 {
                existing.info.clock_port = info.clock_port;
            }
            existing.info.clock_offset_us = info.clock_offset_us;
            existing.info.role = info.role;
            if info.name != "Unknown" {
                existing.info.name = info.name.clone();
            }
        } else {
            let resolved_addr = if addr.port() != 0 && !addr.ip().is_unspecified() {
                addr
            } else {
                info.session_addr.unwrap_or(addr)
            };
            peers.insert(
                info.device_id,
                PeerEntry {
                    info,
                    addr: resolved_addr,
                    last_heartbeat: Instant::now(),
                },
            );
        }
    }

    /// Updates heartbeat liveness, endpoints, and telemetry without allowing
    /// unauthenticated role escalation over an already-registered peer.
    pub fn upsert_heartbeat(&self, mut info: PeerInfo, addr: SocketAddr) {
        let mut peers = self.peers.write().unwrap();
        if addr.port() != 0 && !addr.ip().is_unspecified() && info.session_addr.is_none() {
            info.session_addr = Some(addr);
        }
        if let Some(existing) = peers.get_mut(&info.device_id) {
            existing.last_heartbeat = Instant::now();
            if addr.port() != 0 && !addr.ip().is_unspecified() {
                existing.addr = addr;
                existing.info.session_addr = Some(addr);
            } else if let Some(s_addr) = info.session_addr {
                existing.addr = s_addr;
                existing.info.session_addr = Some(s_addr);
            }
            if info.clock_port != 0 {
                existing.info.clock_port = info.clock_port;
            }
            existing.info.clock_offset_us = info.clock_offset_us;
            if info.name != "Unknown" {
                existing.info.name = info.name.clone();
            }
        } else {
            let resolved_addr = if addr.port() != 0 && !addr.ip().is_unspecified() {
                addr
            } else {
                info.session_addr.unwrap_or(addr)
            };
            peers.insert(
                info.device_id,
                PeerEntry {
                    info,
                    addr: resolved_addr,
                    last_heartbeat: Instant::now(),
                },
            );
        }
    }

    pub fn touch_peer_addr(&self, id: &Uuid, addr: SocketAddr) {
        let mut peers = self.peers.write().unwrap();
        if let Some(existing) = peers.get_mut(id) {
            existing.last_heartbeat = Instant::now();
            if addr.port() != 0 && !addr.ip().is_unspecified() {
                existing.addr = addr;
                existing.info.session_addr = Some(addr);
            }
        }
    }

    pub fn remove(&self, id: &Uuid) {
        let mut peers = self.peers.write().unwrap();
        peers.remove(id);
    }

    pub fn is_alive(&self, id: &Uuid) -> bool {
        let peers = self.peers.read().unwrap();
        peers.contains_key(id)
    }

    pub fn get_role(&self, id: &Uuid) -> Option<Role> {
        let peers = self.peers.read().unwrap();
        peers.get(id).map(|entry| entry.info.role)
    }

    pub fn get_addr(&self, id: &Uuid) -> Option<SocketAddr> {
        let peers = self.peers.read().unwrap();
        peers.get(id).map(|entry| entry.addr)
    }

    pub fn get_clock_port(&self, id: &Uuid) -> Option<u16> {
        let peers = self.peers.read().unwrap();
        peers.get(id).map(|entry| entry.info.clock_port)
    }

    pub fn set_role(&self, id: &Uuid, role: Role) {
        let mut peers = self.peers.write().unwrap();
        if let Some(entry) = peers.get_mut(id) {
            entry.info.role = role;
        }
    }

    pub fn all_alive(&self) -> Vec<(Uuid, PeerEntry)> {
        let peers = self.peers.read().unwrap();
        peers
            .iter()
            .map(|(id, entry)| (*id, entry.clone()))
            .collect()
    }

    pub fn expired_peers(&self, timeout: Duration) -> Vec<Uuid> {
        let peers = self.peers.read().unwrap();
        let now = Instant::now();
        peers
            .iter()
            .filter(|(_, entry)| now.duration_since(entry.last_heartbeat) > timeout)
            .map(|(id, _)| *id)
            .collect()
    }

    pub fn prune_expired(&self, timeout: Duration) -> Vec<Uuid> {
        let mut peers = self.peers.write().unwrap();
        let now = Instant::now();
        let expired: Vec<Uuid> = peers
            .iter()
            .filter(|(_, entry)| now.duration_since(entry.last_heartbeat) > timeout)
            .map(|(id, _)| *id)
            .collect();
        for id in &expired {
            peers.remove(id);
        }
        expired
    }

    pub fn peer_ids(&self) -> Vec<Uuid> {
        let peers = self.peers.read().unwrap();
        let mut ids: Vec<_> = peers.keys().copied().collect();
        ids.sort();
        ids
    }

    pub fn peer_infos(&self) -> Vec<PeerInfo> {
        let peers = self.peers.read().unwrap();
        let mut infos: Vec<_> = peers.values().map(|entry| entry.info.clone()).collect();
        infos.sort_by_key(|info| info.device_id);
        infos
    }

    pub fn peer_addrs(&self) -> Vec<SocketAddr> {
        let peers = self.peers.read().unwrap();
        peers
            .values()
            .map(|entry| entry.addr)
            .filter(|addr| addr.port() != 0 && !addr.ip().is_unspecified())
            .collect()
    }

    pub fn mark_stale(&self, id: &Uuid, elapsed: Duration) {
        let mut peers = self.peers.write().unwrap();
        if let Some(entry) = peers.get_mut(id) {
            entry.last_heartbeat = Instant::now() - elapsed;
        }
    }

    pub fn display_name(&self, id: &Uuid, self_id: Uuid, self_name: &str) -> String {
        let peers = self.peers.read().unwrap();

        let name = if *id == self_id {
            self_name.to_string()
        } else {
            peers
                .get(id)
                .map(|p| p.info.name.clone())
                .unwrap_or_else(|| "Unknown".to_string())
        };

        // Count occurrences of this name across self and all registered peers
        let mut count = 0;
        if self_name == name {
            count += 1;
        }
        for peer in peers.values() {
            if peer.info.name == name {
                count += 1;
            }
        }

        if count > 1 {
            format!("{}#{}", name, &id.to_string()[..4])
        } else {
            name
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::SocketAddr;

    #[test]
    fn test_peer_registry_expiry() {
        let registry = PeerRegistry::new();
        let id = Uuid::new_v4();
        let addr: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        let info = PeerInfo {
            device_id: id,
            name: "Test".into(),
            clock_offset_us: 0,
            last_seen: 0,
            role: crate::protocol::messages::Role::Listener,
            session_addr: Some(addr),
            clock_port: 5870,
        };

        registry.add(
            id,
            PeerEntry {
                info,
                addr,
                last_heartbeat: Instant::now() - Duration::from_secs(5),
            },
        );

        let expired = registry.expired_peers(Duration::from_secs(3));
        assert_eq!(expired.len(), 1, "Should have 1 expired peer");
        assert_eq!(expired[0], id);
    }
}
