use libp2p::swarm::SwarmEvent;
use libp2p::Multiaddr;
use std::env;
use std::error::Error;
use std::time::Duration;
use tokio::io::{self, AsyncBufReadExt};
use libp2p::futures::StreamExt;

use weise::{WeiseTransport, MyBehaviourEvent}; 

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt().init();

    let args: Vec<String> = env::args().collect();
    let is_server = args.contains(&"--server".to_string());

    let mut transport = WeiseTransport::new()?;
    println!("--- WEISE SDK NODE STARTED ---");
    println!("Мій ID: {}", transport.local_peer_id);

    if is_server {
        transport.swarm.listen_on("/ip6/::/tcp/4001".parse()?)?;
        println!("[🐧 SERVER MODE] Нода слухає глобальний IPv6 стек на порту 4001");
    } else {
        transport.swarm.listen_on("/ip6/::/tcp/0".parse()?)?;
        println!("[💻 CLIENT MODE] Відкрито динамічний TCP порт на IPv6-стеку");

        let bootstrap_str = "/ip6/2a02:3102:6a24:9100:a5e2:6710:e765:fc8d/tcp/4001/p2p/12D3KooWCWJqHtggdS5r8K3syFuBjzfLT2ayyQz7UDdwuKK9FsQ5";
        
        if let Ok(bootstrap_addr) = bootstrap_str.parse::<libp2p::Multiaddr>() {
            println!("[🚀 IPv6 P2P] Пробиваємо тунель через чистий IPv6 до Linux ноди...");
            if let Some(libp2p::multiaddr::Protocol::P2p(bootstrap_peer_id)) = bootstrap_addr.iter().last() {
                transport.swarm.behaviour_mut().kademlia.add_address(&bootstrap_peer_id, bootstrap_addr.clone());
                let _ = transport.swarm.dial(bootstrap_addr);
            }
        }
    }

    let mut stdin = io::BufReader::new(io::stdin()).lines();
    let mut noise_timer = tokio::time::interval(Duration::from_secs(10));

    loop {
        tokio::select! {
            line = stdin.next_line() => {
                if let Ok(Some(text)) = line {
                    let text = text.trim();
                    if text.is_empty() { continue; }

                    if text.starts_with('/') {
                        if let Ok(remote_addr) = text.parse::<Multiaddr>() {
                            let _ = transport.swarm.dial(remote_addr);
                        }
                    } else {
                        // Передаємо байти через send_secure
                        let _ = transport.send_secure(text.as_bytes());
                    }
                }
            }

            _ = noise_timer.tick() => {
                let _ = transport.send_noise();
            }

            event = transport.swarm.select_next_some() => match event {
                SwarmEvent::NewListenAddr { address, .. } => {
                    println!("Твоя адреса: {}", address);
                }
                
                SwarmEvent::ConnectionEstablished { peer_id, endpoint, .. } => {
                    println!("🤝 [CONNECTED] Встановлено з'єднання: {}", peer_id);
                    let remote_addr = endpoint.get_remote_address().clone();
                    transport.swarm.behaviour_mut().kademlia.add_address(&peer_id, remote_addr);
                }

                SwarmEvent::OutgoingConnectionError { peer_id, error, .. } => {
                    if let Some(_) = peer_id {
                        println!("❌ [P2P ERROR] Не вдалося з'єднатися: {:?}", error);
                    }
                }

                SwarmEvent::Behaviour(MyBehaviourEvent::Gossipsub(libp2p::gossipsub::Event::Message { propagation_source, message, .. })) => {
                    if let Some(raw_data) = WeiseTransport::unpack(&message.data) {
                        if raw_data.is_empty() { continue; }

                        if raw_data.starts_with(b"GARLIC:") {
                            let garlic_content = &raw_data[7..];
                            println!("\n🧄 [GARLIC PACKET] Отримано часниковий пакет від піра: {}", propagation_source);
                            if !garlic_content.is_empty() {
                                let hop_len = garlic_content[0] as usize;
                                if garlic_content.len() > (1 + hop_len) {
                                    let next_hop = String::from_utf8_lossy(&garlic_content[1..1+hop_len]);
                                    let inner_payload = String::from_utf8_lossy(&garlic_content[1+hop_len..]);
                                    println!(" -> Наступний крок (Next Hop): {}", next_hop);
                                    println!(" -> Зашифровані дані всередині: {}", inner_payload);
                                }
                            }
                        } else {
                            if let Ok(text) = String::from_utf8(raw_data) {
                                println!("\n[💬 MSG] {}: {}", propagation_source, text);
                            }
                        }
                    }
                }

                SwarmEvent::Behaviour(MyBehaviourEvent::Kademlia(kad_event)) => {
                    if let libp2p::kad::Event::RoutingUpdated { peer, is_new_peer, .. } = kad_event {
                        if is_new_peer {
                            println!("[🌌 KADEMLIA DHT] Знайдено нову глобальну ноду: {}", peer);
                        }
                    }
                }

                SwarmEvent::Behaviour(MyBehaviourEvent::Dcutr(dcutr_event)) => {
                    let event_debug = format!("{:?}", dcutr_event);
                    if event_debug.contains("RemoteInitiatedDirectConnectionUpgrade") {
                        if event_debug.contains("Ok") {
                            println!("[⚡ HOLE PUNCHING SUCCESS] Стіну роутера успішно пробито! Прямий тунель встановлено.");
                        } else if event_debug.contains("Err") {
                            println!("[⚠️ HOLE PUNCHING FAIL] Не вдалося автоматично пробити NAT.");
                        }
                    }
                }
                
                _ => {}
            }
        }
    }
}