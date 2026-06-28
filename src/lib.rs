use libp2p::{
    futures::StreamExt,
    identity, noise, tcp, yamux,
    swarm::{SwarmEvent, NetworkBehaviour, Swarm},
    SwarmBuilder, Multiaddr, gossipsub
};

use libp2p::kad::{Behaviour as KadBehaviour, store::MemoryStore};
use libp2p::autonat::Behaviour as AutoNatBehaviour;
use libp2p::dcutr::Behaviour as DcutrBehaviour;
use std::error::Error;
use std::time::Duration;

const PACKET_SIZE: usize = 8192;

#[derive(NetworkBehaviour)]
pub struct MyBehaviour {
    pub gossipsub: gossipsub::Behaviour,
    pub ping: libp2p::ping::Behaviour,
    pub kademlia: KadBehaviour<MemoryStore>,
    pub autonat: AutoNatBehaviour,
    pub dcutr: DcutrBehaviour,
    pub mdns: libp2p::mdns::tokio::Behaviour,
}

pub struct WeiseTransport {
    pub swarm: Swarm<MyBehaviour>,
    pub topic: gossipsub::IdentTopic,
    pub local_peer_id: libp2p::PeerId,
}

pub mod garlic;

pub use garlic::{GarlicPacket, GarlicClove};

impl WeiseTransport {
    pub fn new() -> Result<Self, Box<dyn Error>> {
        let id_keys = identity::Keypair::generate_ed25519();
        let local_peer_id = identity::PeerId::from_public_key(&id_keys.public());

        let gossipsub_config = gossipsub::ConfigBuilder::default()
            .heartbeat_interval(Duration::from_secs(1))
            .validation_mode(gossipsub::ValidationMode::Strict)
            .build()
            .map_err(|e| Box::new(std::io::Error::new(std::io::ErrorKind::Other, e)))?;

        let gossipsub = gossipsub::Behaviour::new(
            gossipsub::MessageAuthenticity::Signed(id_keys.clone()),
            gossipsub_config,
        ).map_err(|e| Box::new(std::io::Error::new(std::io::ErrorKind::Other, e)))?;

        let kad_store = MemoryStore::new(local_peer_id);
        let kademlia = KadBehaviour::new(local_peer_id, kad_store);
        let autonat = AutoNatBehaviour::new(local_peer_id, Default::default());
        let dcutr = DcutrBehaviour::new(local_peer_id);
        
        // 🔥 Оновлений рядок mDNS без помилки tokio::Config
        let mdns = libp2p::mdns::tokio::Behaviour::new(libp2p::mdns::Config::default(), local_peer_id)?;

        // Сучасний метод збірки Swarm
        let mut swarm = SwarmBuilder::with_existing_identity(id_keys)
            .with_tokio()
            .with_tcp(
                libp2p::tcp::Config::default(),
                noise::Config::new,
                yamux::Config::default,
            )?
            .with_behaviour(|_| MyBehaviour {
                gossipsub,
                ping: libp2p::ping::Behaviour::default(),
                kademlia,
                autonat,
                dcutr,
                mdns,
            })?
            .with_swarm_config(|c| c.with_idle_connection_timeout(Duration::from_secs(60)))
            .build();

        let topic = gossipsub::IdentTopic::new("weise-l1-chat");
        swarm.behaviour_mut().gossipsub.subscribe(&topic)?;
        
        Ok(Self { swarm, topic, local_peer_id })
    }

    // 🔒 Повністю бінарний метод для Zelle (приймає &[u8] замість &str)
    pub fn send_secure(&mut self, payload: &[u8]) -> Result<(), Box<dyn Error>> {
        let mut packet = vec![0u8; PACKET_SIZE];
        
        // 1. Записуємо реальну довжину корисних даних (максимум PACKET_SIZE - 2)
        let len = std::cmp::min(payload.len(), PACKET_SIZE - 2);
        let len_bytes = (len as u16).to_be_bytes();
        
        packet[0] = len_bytes[0];
        packet[1] = len_bytes[1];
        
        // 2. Копіюємо байти payload
        packet[2..2+len].copy_from_slice(&payload[..len]);
        
        // 3. Заповнюємо залишок пакета випадковим шумом
        if PACKET_SIZE > (2 + len) {
            let mut rng = rand::thread_rng();
            use rand::RngCore;
            rng.fill_bytes(&mut packet[2+len..]);
        }

        self.swarm.behaviour_mut().gossipsub.publish(self.topic.clone(), packet)?;
        Ok(())
    }

    pub fn send_noise(&mut self) -> Result<(), Box<dyn Error>> {
        self.send_secure(&[])
    }

    // 🌌 Повертає сирі байти Vec<u8> без паддінгу
    pub fn unpack(data: &[u8]) -> Option<Vec<u8>> {
        if data.len() < 2 { return None; }
        
        let len = u16::from_be_bytes([data[0], data[1]]) as usize;
        if data.len() < 2 + len { return None; }
        
        Some(data[2..2+len].to_vec())
    }
}