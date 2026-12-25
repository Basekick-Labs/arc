package arcxrouter

// A planning refusal: why the router does not hand a query to the arcx engine. The
// reason is a cell of the closed arcx_plan counter (internal/metrics/arcx_plan.go);
// detail is for the debug log. Labels are constants so a typo is a build error (the
// counting call sites sit behind the arcx_engine tag, which Arc's CI never compiles).
type refusal struct{ reason, detail string }

// refused reports whether r is a refusal (the zero value means none).
func (r refusal) refused() bool { return r.reason != "" }

func refuse(reason, detail string) refusal { return refusal{reason: reason, detail: detail} }

// The arcx_plan outcome labels (APPEND-ONLY order lives in the metrics package).
const (
	planPlanned                = "planned"
	planNotLocal               = "not_local"
	planNoStoragePath          = "no_storage_path"
	planReadUnparsed           = "read_unparsed"
	planOpenCompactionSQL      = "open_compaction_sql"
	planOpenCompactionSnapshot = "open_compaction_snapshot"
	planOutsideLocal           = "outside_local"
	planNoLocalData            = "no_local_data"
	planNotCanonical           = "not_canonical"
	planOutsideRoot            = "outside_root"
	planNotOneRead             = "not_one_read"
	planStarNoAnchor           = "star_no_anchor"
	planGlobInRoot             = "glob_in_root"
	planUnknownPattern         = "unknown_pattern"
	planVanished               = "vanished"
	planEmptyMeasurement       = "empty_measurement"
	planUnreadable             = "unreadable"
	planSymlink                = "symlink"
	planDroppedName            = "dropped_name"
	planNonRegular             = "non_regular"
	planOddity                 = "oddity"
	planDuplicate              = "duplicate"
	planListError              = "list_error"
	planCanceled               = "canceled"
	planNoFiles                = "no_files"
	planEngineSQL              = "engine_sql"
)
