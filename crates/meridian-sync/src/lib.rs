//! Reusable customer-side synchronization orchestration.

use std::{
   future::{
      Future,
      pending,
   },
   path::{
      Path,
      PathBuf,
   },
   sync::Arc,
   time::Duration,
};

use meridian_credential_store::{
   CredentialKey,
   CredentialStore,
};
use meridian_platform::{
   Producer,
   ProducerContext,
   ProducerError,
   Sender,
   SenderContext,
};
use meridian_store::{
   Outbox,
   OutboxError,
};
use thiserror::Error;
use tokio::{
   sync::{
      Notify,
      watch,
   },
   task::JoinSet,
   time::{
      Instant,
      sleep,
      timeout_at,
   },
};

const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);
const WORKER_FAILURE_GRACE: Duration = Duration::from_secs(1);

/// Runs producer polling and outbound delivery with customer-controlled
/// credentials and database access.
pub struct SyncEngine {
   credential_store: Arc<dyn CredentialStore>,
   outbox:           Outbox,
   producers:        Vec<Box<dyn Producer>>,
   sender:           Box<dyn Sender>,
   poll_interval:    Duration,
   retry_delay:      Duration,
}

#[bon::bon]
impl SyncEngine {
   /// Opens the database, then constructs the producers and sender.
   pub async fn open(
      database_path: &Path,
      credential_store: Arc<dyn CredentialStore>,
      create_producers: impl FnOnce() -> Result<Vec<Box<dyn Producer>>, ProducerError>,
      create_sender: impl FnOnce() -> Box<dyn Sender>,
   ) -> Result<Self, SyncEngineStartupError> {
      let outbox = Outbox::open_or_create(database_path)
         .await
         .map_err(|source| {
            SyncEngineStartupError::Database {
               path: database_path.to_path_buf(),
               source,
            }
         })?;
      Ok(Self::builder()
         .credential_store(credential_store)
         .outbox(outbox)
         .producers(create_producers()?)
         .sender(create_sender())
         .build())
   }

   /// Creates an engine with a credential store, an outbox, producers, and a
   /// sender.
   #[builder(start_fn = builder)]
   pub fn new(
      credential_store: Arc<dyn CredentialStore>,
      outbox: Outbox,
      producers: Vec<Box<dyn Producer>>,
      sender: Box<dyn Sender>,
      #[builder(default = Duration::from_secs(60))] poll_interval: Duration,
      #[builder(default = Duration::from_secs(5))] retry_delay: Duration,
   ) -> Self {
      Self {
         credential_store,
         outbox,
         producers,
         sender,
         poll_interval,
         retry_delay,
      }
   }

   /// Runs the producers and sender until a worker exits unexpectedly or the
   /// future is cancelled.
   pub async fn run(self) -> Result<(), SyncEngineError> {
      self.run_until(pending()).await
   }

   /// Runs the producers and sender until shutdown or an unexpected worker
   /// exit.
   ///
   /// Workers get five seconds to finish in-flight operations during requested
   /// shutdown. An unexpected worker exit limits the remaining wait to one
   /// second. The engine cancels workers that exceed the deadline.
   pub async fn run_until(self, shutdown: impl Future<Output = ()>) -> Result<(), SyncEngineError> {
      if self.poll_interval.is_zero() || self.retry_delay.is_zero() {
         return Err(SyncEngineError::InvalidInterval);
      }

      let resources = Arc::new(EngineResources {
         credential_store: self.credential_store,
         outbox:           self.outbox,
         outbox_notify:    Notify::new(),
      });
      let (stop, stopping) = watch::channel(false);
      let mut tasks = JoinSet::new();
      tasks.spawn(run_sender(
         self.sender,
         Arc::clone(&resources),
         self.retry_delay,
         stopping.clone(),
      ));
      for producer in self.producers {
         tasks.spawn(run_producer(
            producer,
            Arc::clone(&resources),
            self.poll_interval,
            stopping.clone(),
         ));
      }

      let mut failed = tokio::select! {
         () = shutdown => false,
         _ = tasks.join_next() => true,
      };
      stop.send_replace(true);
      let shutdown_deadline = Instant::now() + SHUTDOWN_GRACE;
      while !failed {
         match timeout_at(shutdown_deadline, tasks.join_next()).await {
            Ok(Some(result)) => failed = result.is_err(),
            Ok(None) => return Ok(()),
            Err(_) => {
               tasks.abort_all();
               return Err(SyncEngineError::ShutdownTimedOut);
            },
         }
      }

      let failure_deadline = shutdown_deadline.min(Instant::now() + WORKER_FAILURE_GRACE);
      let _ = timeout_at(failure_deadline, async {
         while tasks.join_next().await.is_some() {}
      })
      .await;
      tasks.abort_all();
      Err(SyncEngineError::WorkerFailed)
   }
}

struct EngineResources {
   credential_store: Arc<dyn CredentialStore>,
   outbox:           Outbox,
   outbox_notify:    Notify,
}

impl EngineResources {
   async fn poll(&self, producer: &dyn Producer) -> Result<(), SyncEngineError> {
      let context = ProducerContext::new(self.credential_store.as_ref(), &self.outbox);
      let result = producer.poll(context).await;
      self.outbox_notify.notify_one();
      result?;
      Ok(())
   }
}

async fn run_producer(
   producer: Box<dyn Producer>,
   resources: Arc<EngineResources>,
   poll_interval: Duration,
   mut stopping: watch::Receiver<bool>,
) {
   while !*stopping.borrow() {
      if resources.poll(producer.as_ref()).await.is_err() {
         tracing::warn!(platform = ?producer.platform(), "Producer poll failed");
      }

      tokio::select! {
         _ = stopping.changed() => break,
         () = sleep(poll_interval) => {}
      }
   }
}

async fn run_sender(
   sender: Box<dyn Sender>,
   resources: Arc<EngineResources>,
   retry_delay: Duration,
   mut stopping: watch::Receiver<bool>,
) {
   while !*stopping.borrow() {
      let key = resources.credential_store.get(CredentialKey::MeridianCloud);
      let context = SenderContext::new(key, &resources.outbox);
      let result = sender.flush(context).await;
      if result.is_err() {
         tracing::warn!("Outbox flush failed");
      }

      tokio::select! {
         _ = stopping.changed() => break,
         () = async {
            if result.is_ok() {
               resources.outbox_notify.notified().await;
            } else {
               sleep(retry_delay).await;
            }
         } => {}
      }
   }
}

#[derive(Debug, Error)]
pub enum SyncEngineStartupError {
   #[error("Could not open database {path}: {source}")]
   Database {
      path:   PathBuf,
      #[source]
      source: OutboxError,
   },
   #[error("Could not create sources: {0}")]
   Sources(#[from] ProducerError),
}

#[derive(Debug, Error)]
pub enum SyncEngineError {
   #[error("The producer poll interval and sender retry delay must both be positive.")]
   InvalidInterval,
   #[error("A synchronization worker failed unexpectedly.")]
   WorkerFailed,
   #[error("The synchronization workers did not finish before the shutdown deadline.")]
   ShutdownTimedOut,
   #[error(transparent)]
   Outbox(#[from] OutboxError),
   #[error(transparent)]
   Producer(#[from] ProducerError),
}

#[cfg(test)]
mod tests {
   use std::{
      cell::Cell,
      collections::HashSet,
      env,
      fs,
      future::pending,
      path::PathBuf,
      process,
      sync::atomic::{
         AtomicBool,
         AtomicUsize,
         Ordering,
      },
      time::Duration,
   };

   use async_trait::async_trait;
   use meridian_credential_store::{
      CredentialKey,
      SecretString,
   };
   use meridian_platform::{
      Sender,
      SenderContext,
      SenderError,
      create_sources,
      steam::SteamError,
   };
   use meridian_store::{
      BatchOutcome,
      BatchProcessHandler,
      BatchProcessType,
      Platform,
   };
   use tokio::{
      sync::{
         Notify,
         mpsc,
         oneshot,
         watch,
      },
      time::timeout,
   };

   use super::{
      Arc,
      CredentialStore,
      Outbox,
      OutboxError,
      Producer,
      ProducerContext,
      ProducerError,
      SHUTDOWN_GRACE,
      SyncEngine,
      SyncEngineError,
      WORKER_FAILURE_GRACE,
   };

   struct TestCredentials(SecretString);

   impl CredentialStore for TestCredentials {
      fn get(&self, key: CredentialKey) -> &SecretString {
         assert_eq!(key, CredentialKey::MeridianCloud);
         &self.0
      }
   }

   struct TestProducer {
      needs_connection: bool,
      polls:            mpsc::UnboundedSender<bool>,
      release:          watch::Receiver<bool>,
      fails:            bool,
   }

   #[async_trait]
   impl Producer for TestProducer {
      fn platform(&self) -> Platform {
         Platform::Steam
      }

      async fn poll(&self, context: ProducerContext<'_>) -> Result<(), ProducerError> {
         if self.needs_connection {
            drop(context.connection().await?);
            let mut transaction = context.begin_write().await?;
            let batches = BatchProcessHandler;
            let batch_id = batches
               .open_batch_process(
                  &mut transaction,
                  Platform::Steam,
                  BatchProcessType::FinancialIngestion,
               )
               .await?;
            batches
               .close_batch_process(&mut transaction, batch_id, BatchOutcome::Successful)
               .await?;
            transaction.commit().await.unwrap();
         }
         self.polls.send(self.needs_connection).unwrap();
         let mut release = self.release.clone();
         release.wait_for(|ready| *ready).await.unwrap();
         if self.fails {
            return Err(SteamError::UnrecognizedGame.into());
         }
         Ok(())
      }
   }

   struct TestSender {
      flushes:   mpsc::UnboundedSender<()>,
      fail_once: AtomicBool,
   }

   #[async_trait]
   impl Sender for TestSender {
      async fn flush(&self, context: SenderContext<'_>) -> Result<(), SenderError> {
         context
            .begin_write()
            .await?
            .rollback()
            .await
            .map_err(OutboxError::from)?;
         self.flushes.send(()).unwrap();
         if self.fail_once.swap(false, Ordering::Relaxed) {
            return Err(SenderError::DispatchUnavailable);
         }
         Ok(())
      }
   }

   struct PanickingProducer {
      sender_started: Arc<Notify>,
   }

   #[async_trait]
   impl Producer for PanickingProducer {
      fn platform(&self) -> Platform {
         Platform::Steam
      }

      async fn poll(&self, _context: ProducerContext<'_>) -> Result<(), ProducerError> {
         self.sender_started.notified().await;
         panic!("synthetic producer failure");
      }
   }

   struct StalledSender {
      started: Arc<Notify>,
      dropped: Arc<Notify>,
   }

   #[async_trait]
   impl Sender for StalledSender {
      async fn flush(&self, _context: SenderContext<'_>) -> Result<(), SenderError> {
         self.started.notify_one();
         pending().await
      }
   }

   impl Drop for StalledSender {
      fn drop(&mut self) {
         self.dropped.notify_one();
      }
   }

   fn test_database_path() -> PathBuf {
      static NEXT_DATABASE: AtomicUsize = AtomicUsize::new(0);
      env::temp_dir().join(format!(
         "meridian-engine-{}-{}.db",
         process::id(),
         NEXT_DATABASE.fetch_add(1, Ordering::Relaxed)
      ))
   }

   async fn test_outbox() -> (PathBuf, Outbox) {
      let path = test_database_path();
      fs::File::create_new(&path).unwrap();
      let outbox = Outbox::open(&path).await.unwrap();
      (path, outbox)
   }

   #[tokio::test]
   async fn opens_the_database_before_creating_producers_and_sender() {
      let path = test_database_path();
      let producers_created = Cell::new(false);
      let (flushes, _attempts) = mpsc::unbounded_channel();
      let engine = SyncEngine::open(
         &path,
         Arc::new(TestCredentials(SecretString::from("SYNTHETIC"))),
         || {
            assert!(fs::metadata(&path).unwrap().len() > 0);
            producers_created.set(true);
            Ok(Vec::new())
         },
         || {
            assert!(producers_created.get());
            Box::new(TestSender {
               flushes,
               fail_once: AtomicBool::new(false),
            })
         },
      )
      .await
      .unwrap();
      drop(engine);
      let _ = fs::remove_file(path);
   }

   #[test]
   fn source_factory_rejects_unavailable_steam_collection() {
      assert!(create_sources(HashSet::new()).unwrap().is_empty());
      assert!(matches!(
         create_sources(HashSet::from([Platform::Steam])),
         Err(ProducerError::CollectionUnavailable(Platform::Steam))
      ));
   }

   #[tokio::test]
   async fn worker_failure_cancels_a_stalled_sibling() {
      let (path, outbox) = test_outbox().await;
      let sender_started = Arc::new(Notify::new());
      let sender_dropped = Arc::new(Notify::new());
      let engine = SyncEngine::builder()
         .credential_store(Arc::new(TestCredentials(SecretString::from("SYNTHETIC"))))
         .outbox(outbox)
         .producers(vec![Box::new(PanickingProducer {
            sender_started: Arc::clone(&sender_started),
         })])
         .sender(Box::new(StalledSender {
            started: sender_started,
            dropped: Arc::clone(&sender_dropped),
         }))
         .build();

      let result = timeout(WORKER_FAILURE_GRACE + Duration::from_secs(5), async {
         assert!(matches!(
            engine.run().await,
            Err(SyncEngineError::WorkerFailed)
         ));
         sender_dropped.notified().await;
      })
      .await;
      let _ = fs::remove_file(path);
      result.expect("the stalled sender must be cancelled after the worker failure");
   }

   #[tokio::test]
   async fn requested_shutdown_cancels_a_stalled_worker_at_the_deadline() {
      let (path, outbox) = test_outbox().await;
      let sender_started = Arc::new(Notify::new());
      let sender_dropped = Arc::new(Notify::new());
      let engine = SyncEngine::builder()
         .credential_store(Arc::new(TestCredentials(SecretString::from("SYNTHETIC"))))
         .outbox(outbox)
         .producers(Vec::new())
         .sender(Box::new(StalledSender {
            started: Arc::clone(&sender_started),
            dropped: Arc::clone(&sender_dropped),
         }))
         .build();

      let result = timeout(SHUTDOWN_GRACE + Duration::from_secs(5), async {
         assert!(matches!(
            engine.run_until(sender_started.notified()).await,
            Err(SyncEngineError::ShutdownTimedOut)
         ));
         sender_dropped.notified().await;
      })
      .await;
      let _ = fs::remove_file(path);
      result.expect("the stalled sender must be cancelled after the shutdown deadline");
   }

   #[tokio::test]
   async fn producers_poll_independently_and_notify_the_sender_on_completion() {
      let (path, outbox) = test_outbox().await;
      let (polls, mut polled) = mpsc::unbounded_channel();
      let (flushes, mut attempts) = mpsc::unbounded_channel();
      let (release_first, first_gate) = watch::channel(false);
      let (release_second, second_gate) = watch::channel(false);
      let (stop, shutdown) = oneshot::channel();
      let producers: Vec<Box<dyn Producer>> = vec![
         Box::new(TestProducer {
            needs_connection: true,
            polls:            polls.clone(),
            release:          first_gate,
            fails:            false,
         }),
         Box::new(TestProducer {
            needs_connection: false,
            polls,
            release: second_gate,
            fails: true,
         }),
      ];
      let engine = SyncEngine::builder()
         .credential_store(Arc::new(TestCredentials(SecretString::from("SYNTHETIC"))))
         .outbox(outbox)
         .producers(producers)
         .sender(Box::new(TestSender {
            flushes,
            fail_once: AtomicBool::new(false),
         }))
         .poll_interval(Duration::from_millis(10))
         .build();
      let running = tokio::spawn(engine.run_until(async { shutdown.await.unwrap() }));

      let result = timeout(Duration::from_secs(5), async {
         assert_eq!(attempts.recv().await, Some(()));
         let first = polled.recv().await.unwrap();
         let second = polled.recv().await.unwrap();
         assert_ne!(first, second);

         release_second.send(true).unwrap();
         assert_eq!(attempts.recv().await, Some(()));
         assert_eq!(polled.recv().await, Some(false));

         stop.send(()).unwrap();
         release_first.send(true).unwrap();
         running.await.unwrap().unwrap();
      })
      .await;
      let _ = fs::remove_file(path);
      result.unwrap();
   }

   #[tokio::test]
   async fn startup_flush_retries_without_producer_notifications() {
      let (path, outbox) = test_outbox().await;
      let (flushes, mut attempts) = mpsc::unbounded_channel();
      let (stop, shutdown) = oneshot::channel();
      let engine = SyncEngine::builder()
         .credential_store(Arc::new(TestCredentials(SecretString::from("SYNTHETIC"))))
         .outbox(outbox)
         .producers(Vec::new())
         .sender(Box::new(TestSender {
            flushes,
            fail_once: AtomicBool::new(true),
         }))
         .retry_delay(Duration::from_millis(10))
         .build();
      let running = tokio::spawn(engine.run_until(async { shutdown.await.unwrap() }));

      let result = timeout(Duration::from_secs(5), async {
         assert_eq!(attempts.recv().await, Some(()));
         assert_eq!(attempts.recv().await, Some(()));
         stop.send(()).unwrap();
         running.await.unwrap().unwrap();
      })
      .await;
      let _ = fs::remove_file(path);
      result.unwrap();
   }
}
