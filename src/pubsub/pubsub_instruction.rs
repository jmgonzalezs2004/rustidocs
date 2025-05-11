/*

Comento los archivos pub/sub porque me daban errores de compilación

use crate::network::client_id::ClientId;
use crate::network::resp_message::RespMessage;

pub enum PubSubInstruction {
    Subscribe(ClientId),
    Unsubscribe(ClientId),
    Publish(RespMessage),
}

impl PubSubInstruction {
    pub fn subscribe(client_id: ClientId) -> Self {
        PubSubInstruction::Subscribe(client_id)
    }

    pub fn unsubscribe(client_id: ClientId) -> Self {
        PubSubInstruction::Unsubscribe(client_id)
    }

    pub fn publish(message: RespMessage) -> Self {
        PubSubInstruction::Publish(message)
    }
}
    */