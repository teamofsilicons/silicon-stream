//! Rooms as the API works with them: in Postgres and on one of several copies
//! ([`crate::cluster`]), or in memory when there is only this program (development mode
//! without a database).

use std::sync::Arc;

use axum::http::StatusCode;
use silicon_stream_proto::{AccountUuid, RoomLive, codes};
use uuid::Uuid;

use crate::cluster::{Place, Unavailable};
use crate::http::Failure;
use crate::hub::Hub;
use crate::live::LiveRoom;
use crate::rooms::{InsertError, OwnerKey, RoomConfig};
use crate::store::{Changed, Listed};

type Answer<T> = Result<T, Failure>;

impl From<Unavailable> for Failure {
    fn from(_: Unavailable) -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            codes::SERVER_BUSY,
            "The server cannot reach its database right now.",
        )
        .hint("Try again in a moment.")
    }
}

impl From<InsertError> for Failure {
    fn from(e: InsertError) -> Self {
        match e {
            InsertError::Closed => Self::shutting_down(),
            InsertError::TooManyRooms => Self::new(
                StatusCode::CONFLICT,
                codes::TOO_MANY_ROOMS,
                "Too many rooms.",
            ),
        }
    }
}

/// How many are in a room that no copy runs.
const NOBODY: RoomLive = RoomLive::Counts {
    members: 0,
    tracks: 0,
};

impl Hub {
    /// Where a room is.
    pub(crate) async fn find(&self, id: Uuid) -> Result<Place, Unavailable> {
        match &self.cluster {
            Some(cluster) => cluster.find(id).await,
            None => Ok(self.rooms.get(&id).map_or(Place::NoRoom, Place::Here)),
        }
    }

    /// The live room, on this copy unless another one runs it. Only for somebody who may use
    /// it: a stranger never makes a copy the home of a room.
    pub(crate) async fn take(&self, id: Uuid) -> Result<Place, Unavailable> {
        match &self.cluster {
            Some(cluster) => cluster.take(id).await,
            None => self.find(id).await,
        }
    }

    /// Saves a new room, unless its owner has too many.
    pub(crate) async fn create(&self, config: RoomConfig) -> Answer<RoomConfig> {
        let max = self.config.max_rooms_per_owner;
        let too_many = || {
            Failure::new(
                StatusCode::CONFLICT,
                codes::TOO_MANY_ROOMS,
                format!("You already own {max} rooms, the most one account may own."),
            )
            .hint("Delete rooms you no longer need (DELETE /v1/rooms/{room}).")
        };
        if let Some(cluster) = &self.cluster {
            let saved = cluster.store().create(config, max).await;
            return saved.map_err(Unavailable::from)?.ok_or_else(too_many);
        }
        match self.rooms.insert(config.clone(), Some(max)) {
            Ok(_) => Ok(config),
            Err(InsertError::TooManyRooms) => Err(too_many()),
            Err(e) => Err(e.into()),
        }
    }

    /// Changes a room's settings.
    pub(crate) async fn change(
        &self,
        id: Uuid,
        change: impl FnOnce(&mut RoomConfig) + Send + 'static,
    ) -> Answer<RoomConfig> {
        match &self.cluster {
            Some(cluster) => changed(cluster.change(id, change).await?),
            None => self
                .rooms
                .get(&id)
                .and_then(|room| room.reconfigure(change))
                .ok_or_else(Failure::not_found),
        }
    }

    /// Deletes a room; everybody in it is kicked.
    pub(crate) async fn delete(&self, id: Uuid) -> Answer<()> {
        if let Some(cluster) = &self.cluster {
            return changed(cluster.delete(id).await?).map(drop);
        }
        let room = self
            .rooms
            .remove(&id)
            .map_err(|_| Failure::shutting_down())?;
        if let Some(room) = room {
            room.delete();
        }
        Ok(())
    }

    /// The personal rooms an account owns, oldest first.
    pub(crate) async fn owned_by(&self, account: &AccountUuid) -> Answer<Vec<Listed>> {
        let Some(cluster) = &self.cluster else {
            return Ok(listed(&self.rooms.owned_by(account)));
        };
        let owner = [OwnerKey::Personal(*account).to_string()];
        let rooms = cluster.store().owned_by(&owner).await;
        Ok(self.with_live(rooms.map_err(Unavailable::from)?))
    }

    /// The personal rooms of others whose join rule names the account, oldest first.
    pub(crate) async fn shared_with(&self, account: &AccountUuid) -> Answer<Vec<Listed>> {
        let Some(cluster) = &self.cluster else {
            return Ok(listed(&self.rooms.shared_with(account)));
        };
        let rooms = cluster.store().shared_with(&account.to_string()).await;
        Ok(self.with_live(rooms.map_err(Unavailable::from)?))
    }

    /// Whether any organization has a room.
    pub(crate) async fn organizations_have_rooms(&self) -> Answer<bool> {
        match &self.cluster {
            Some(cluster) => {
                let any = cluster.store().organizations_have_rooms().await;
                Ok(any.map_err(Unavailable::from)?)
            }
            None => Ok(self
                .rooms
                .all()
                .iter()
                .any(|r| r.with_config(|c| c.organization.is_some()))),
        }
    }

    /// The rooms of these organizations, oldest first.
    pub(crate) async fn rooms_of_organizations(&self, ids: Vec<String>) -> Answer<Vec<Listed>> {
        let Some(cluster) = &self.cluster else {
            let mut rooms = self.rooms.all();
            rooms.retain(|r| {
                r.with_config(|c| c.organization.as_ref().is_some_and(|o| ids.contains(&o.id)))
            });
            rooms.sort_by_key(|r| r.id());
            return Ok(listed(&rooms));
        };
        let owners: Vec<String> = ids
            .into_iter()
            .map(|id| OwnerKey::Organization(id).to_string())
            .collect();
        let rooms = cluster.store().owned_by(&owners).await;
        Ok(self.with_live(rooms.map_err(Unavailable::from)?))
    }

    /// The counts of rooms on this copy are known better here than in Postgres.
    fn with_live(&self, mut rooms: Vec<Listed>) -> Vec<Listed> {
        for (config, members, tracks) in &mut rooms {
            if let Some(room) = self.rooms.get(&config.id).filter(|r| r.is_open()) {
                (*members, *tracks) = room.counts();
            }
        }
        rooms
    }
}

/// The counts of a room as the API shows them.
pub(crate) fn counts(room: Option<&Arc<LiveRoom>>) -> RoomLive {
    room.map_or(NOBODY, |room| room.live_counts())
}

fn listed(rooms: &[Arc<LiveRoom>]) -> Vec<Listed> {
    rooms
        .iter()
        .filter_map(|room| {
            let (members, tracks) = room.counts();
            Some((room.config_versioned()?.0, members, tracks))
        })
        .collect()
}

fn changed(changed: Changed) -> Answer<RoomConfig> {
    match changed {
        Changed::Done(config) => Ok(*config),
        Changed::NoRoom => Err(Failure::not_found()),
        Changed::Elsewhere => Err(Failure::moved()),
    }
}
