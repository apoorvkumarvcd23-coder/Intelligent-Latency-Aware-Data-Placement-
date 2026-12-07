# MLlib checkpoint on graceful shutdown

The Compose engine uses its `model_store` volume for the most recently saved
native Spark `LinearRegressionModel`. On graceful engine stop, a model trained
in that process is saved under a new immutable directory. The current pointer
is replaced only after the model write completes. A failed save leaves the
previous pointer available. The engine is the single owner of this model volume.

Startup checks checkpoint format, Spark version, ordered feature names and a
fingerprint of the placement, dataset and training settings before loading.
Missing checkpoints start with EMA. Incompatible or unreadable checkpoints
are logged, and EMA operates while the engine collects new training windows.
The Kafka offsets, training buffer, scoring history and Redis cache have their
own lifecycles. Reload restores the fitted model and its training row count.

The integration workflow trains and reloads from two separate Spark process
lifetimes. It checks both predictions against the pre-stop values and rejects
a changed EMA feature configuration. The checkpoint is a graceful shutdown
mechanism. A sudden kill may lose training since the last successful save.
