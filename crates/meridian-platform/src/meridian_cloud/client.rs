/// Identifies clients that can be injected into a Meridian Cloud sender.
pub trait MeridianClient: Send + Sync {}

pub(super) struct UnavailableMeridianClient;

impl MeridianClient for UnavailableMeridianClient {}
