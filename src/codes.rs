// Project:   dfe-clickhouse
// File:      src/codes.rs
// Purpose:   Which server exception codes a retry can clear
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Which server exception codes a retry can clear.
//!
//! A code is listed only where no value in a row can raise it, through the
//! INSERT itself or a view, because a retry without end stops a table and a
//! dead letter keeps the row. A code that could be either is off the lists, and
//! so is one this crate has never seen.
//!
//! The exception is a server short of time, memory or disk (159, 173, 241, 243
//! and 74 to 76). Every batch raises those while it lasts, and dead-lettering
//! through it would empty the queue. One row can too: a very large one, or one a
//! view hands to `file()` or an executable function.
//!
//! Names are from the server's `src/Common/ErrorCodes.cpp`.

/// Codes that clear on their own, so the same command may work a moment later.
#[rustfmt::skip]
const TRANSIENT: &[i32] = &[
    95, // CANNOT_READ_FROM_SOCKET
    96, // CANNOT_WRITE_TO_SOCKET
    159, // TIMEOUT_EXCEEDED
    173, // CANNOT_ALLOCATE_MEMORY
    198, // DNS_ERROR
    201, // QUOTA_EXCEEDED -- the quota interval resets
    202, // TOO_MANY_SIMULTANEOUS_QUERIES
    203, // NO_FREE_CONNECTION
    209, // SOCKET_TIMEOUT
    210, // NETWORK_ERROR
    225, // NO_ZOOKEEPER
    236, // ABORTED -- a shutdown or an operator KILL
    241, // MEMORY_LIMIT_EXCEEDED
    242, // TABLE_IS_READ_ONLY -- a replica without its Keeper session
    244, // UNEXPECTED_ZOOKEEPER_ERROR
    252, // TOO_MANY_PARTS
    254, // NO_ACTIVE_REPLICAS
    279, // ALL_CONNECTION_TRIES_FAILED
    285, // TOO_FEW_LIVE_REPLICAS
    286, // UNSATISFIED_QUORUM_FOR_PREVIOUS_WRITE
    289, // REPLICA_IS_NOT_IN_QUORUM
    319, // UNKNOWN_STATUS_OF_INSERT -- the server lost track of whether it stored the rows
    364, // RECEIVED_ERROR_TOO_MANY_REQUESTS -- a 429 from a store the server reads
    369, // ALL_REPLICAS_ARE_STALE
    384, // PART_IS_TEMPORARILY_LOCKED
    416, // REPLICA_STATUS_CHANGED -- the replica lost its Keeper session mid-insert
    439, // CANNOT_SCHEDULE_TASK
    473, // DEADLOCK_AVOIDED
    529, // NOT_A_LEADER
    574, // DISTRIBUTED_TOO_MANY_PENDING_BYTES
    659, // UNKNOWN_STATUS_OF_TRANSACTION -- as 319, for a transaction
    700, // USER_SESSION_LIMIT_EXCEEDED
    733, // TABLE_IS_BEING_RESTARTED
    738, // PART_IS_LOCKED
    745, // SERVER_OVERLOADED
    749, // TCP_CONNECTION_LIMIT_REACHED
    762, // HTTP_CONNECTION_LIMIT_REACHED
    904, // TOO_MANY_UNAVAILABLE_SHARDS
    999, // KEEPER_EXCEPTION
];

/// Codes that clear once someone acts, or once the server settles: a disk, a
/// replica, a grant, a setting.
#[rustfmt::skip]
const FIXABLE: &[i32] = &[
    // Stopped on purpose, or cut short by a restart, and the insert is still wanted.
    394,  // QUERY_WAS_CANCELLED
    667,  // NOT_INITIALIZED
    668,  // INVALID_STATE
    694,  // ASYNC_LOAD_CYCLE
    695,  // ASYNC_LOAD_FAILED
    696,  // ASYNC_LOAD_CANCELED
    722,  // ASYNC_LOAD_WAIT_FAILED
    735,  // QUERY_WAS_CANCELLED_BY_CLIENT
    1004, // STARTUP_SCRIPTS_ERROR
    // A server fault that names no row. `LOGICAL_ERROR` and the catch-alls for an
    // exception the server did not wrap are off the list, since one row can trip a bug.
    263, // CANNOT_COMPILE_CODE
    710, // FAULT_INJECTED
    734, // CANNOT_WRITE_AFTER_BUFFER_CANCELED
    // The OS, or the disk under the table. `file()` in a view opens a path a row
    // names, so `FILE_DOESNT_EXIST` and `DATABASE_ACCESS_DENIED` are off the list.
    23,  // CANNOT_READ_FROM_ISTREAM
    24,  // CANNOT_WRITE_TO_OSTREAM
    74,  // CANNOT_READ_FROM_FILE_DESCRIPTOR
    75,  // CANNOT_WRITE_TO_FILE_DESCRIPTOR
    76,  // CANNOT_OPEN_FILE -- also a disk with no inode left
    77,  // CANNOT_CLOSE_FILE
    83,  // DIRECTORY_DOESNT_EXIST
    84,  // DIRECTORY_ALREADY_EXISTS
    87,  // CANNOT_SEEK_THROUGH_FILE
    88,  // CANNOT_TRUNCATE_FILE
    109, // CANNOT_BLOCK_SIGNAL
    110, // CANNOT_UNBLOCK_SIGNAL
    111, // CANNOT_MANIPULATE_SIGSET
    112, // CANNOT_WAIT_FOR_SIGNAL
    114, // CANNOT_CLOCK_GETTIME
    172, // CANNOT_CREATE_DIRECTORY
    204, // CANNOT_FSYNC
    214, // CANNOT_STATVFS
    239, // CANNOT_MUNMAP
    240, // CANNOT_MREMAP
    243, // NOT_ENOUGH_SPACE
    272, // CANNOT_IO_SUBMIT
    273, // CANNOT_IO_GETEVENTS
    274, // AIO_READ_ERROR
    275, // AIO_WRITE_ERROR
    294, // CANNOT_WRITE_TO_FILE
    298, // CANNOT_PIPE
    299, // CANNOT_FORK
    300, // CANNOT_DLSYM
    301, // CANNOT_CREATE_CHILD_PROCESS
    303, // CANNOT_SELECT
    304, // CANNOT_WAITPID
    361, // SEEK_POSITION_OUT_OF_BOUND
    363, // CANNOT_CREATE_IO_BUFFER
    380, // CANNOT_KILL
    400, // CANNOT_STAT
    402, // CANNOT_IOSETUP
    411, // PTHREAD_ERROR
    412, // NETLINK_ERROR
    413, // CANNOT_SET_SIGNAL_HANDLER
    423, // CANNOT_GETTIMEOFDAY
    424, // CANNOT_LINK
    425, // SYSTEM_ERROR -- an OS resource such as open files
    429, // FAILED_TO_GETPWUID
    430, // MISMATCHING_USERS_FOR_PROCESS_AND_DATA
    445, // CANNOT_MPROTECT
    458, // CANNOT_UNLINK
    459, // CANNOT_SET_THREAD_PRIORITY
    460, // CANNOT_CREATE_TIMER
    461, // CANNOT_SET_TIMER_PERIOD
    463, // CANNOT_FCNTL
    466, // INSECURE_PATH
    468, // CANNOT_PTHREAD_ATTR
    481, // PATH_ACCESS_DENIED
    502, // CANNOT_SIGQUEUE
    504, // FILE_ALREADY_EXISTS
    521, // ATOMIC_RENAME_FAIL
    531, // CANNOT_FSTAT
    555, // ROCKSDB_ERROR
    566, // CANNOT_RMDIR
    573, // EPOLL_ERROR
    586, // CANNOT_CREATE_FILE
    590, // CANNOT_SYSCONF
    615, // CANNOT_ADVISE
    625, // IO_SETUP_ERROR
    631, // UNKNOWN_FILE_SIZE
    635, // CANNOT_POLL
    641, // CANNOT_APPEND_TO_FILE
    661, // CANNOT_SEND_SIGNAL
    662, // FS_METADATA_ERROR
    678, // IO_URING_INIT_FAILED
    679, // IO_URING_SUBMIT_ERROR
    757, // CANNOT_GET_THREAD_PRIORITY
    // Bytes damaged on the disk or in transit. No function decompresses a value
    // or decrypts one as a file.
    40,  // CHECKSUM_DOESNT_MATCH
    271, // CANNOT_DECOMPRESS
    592, // DATA_ENCRYPTION_ERROR
    // A part, a replica or a Distributed table's shard.
    91,   // SIZES_OF_MARKS_FILES_ARE_INCONSISTENT
    218,  // TABLE_IS_DROPPED
    221,  // NO_SUCH_INTERSERVER_IO_ENDPOINT
    224,  // REPLICA_IS_ALREADY_ACTIVE
    226,  // NO_FILE_IN_DATA_PART
    227,  // UNEXPECTED_FILE_IN_DATA_PART
    228,  // BAD_SIZE_OF_FILE_IN_DATA_PART
    230,  // NOT_FOUND_EXPECTED_DATA_PART
    231,  // TOO_MANY_UNEXPECTED_DATA_PARTS
    232,  // NO_SUCH_DATA_PART
    234,  // NO_REPLICA_HAS_PART
    235,  // DUPLICATE_DATA_PART
    251,  // NO_SUCH_REPLICA
    255,  // TOO_MANY_RETRIES_TO_FETCH_PARTS
    265,  // NO_AVAILABLE_REPLICA
    266,  // MISMATCH_REPLICAS_DATA_SOURCES
    297,  // SHARD_HAS_NO_CONNECTIONS
    308,  // UNEXPECTED_NODE_IN_ZOOKEEPER
    341,  // UNFINISHED
    342,  // METADATA_MISMATCH
    345,  // TABLE_DIFFERS_TOO_MUCH
    371,  // INCONSISTENT_CLUSTER_DEFINITION
    415,  // ALL_REPLICAS_LOST
    519,  // NO_REMOTE_SHARD_AVAILABLE
    564,  // INTERSERVER_SCHEME_DOESNT_MATCH
    568,  // RAFT_ERROR
    571,  // DATABASE_REPLICATION_FAILED
    587,  // CONCURRENT_ACCESS_NOT_SUPPORTED
    588,  // DISTRIBUTED_BROKEN_BATCH_INFO
    589,  // DISTRIBUTED_BROKEN_BATCH_FILES
    593,  // ZERO_COPY_REPLICATION_ERROR
    692,  // TOO_MANY_MUTATIONS
    701,  // CLUSTER_DOESNT_EXIST
    709,  // CANNOT_GET_REPLICATED_DATABASE_SNAPSHOT
    713,  // BROKEN_PROJECTION
    714,  // UNEXPECTED_CLUSTER
    740,  // POTENTIALLY_BROKEN_DATA_PART
    741,  // TABLE_UUID_MISMATCH
    774,  // TABLE_IS_PERMANENTLY_READ_ONLY
    775,  // STATELESS_WORKER_DISCOVERY_ERROR
    780,  // SW_SERVER_NO_WORKERS_AVAILABLE
    1010, // UNIQUE_KEY_DENSE_INDEX_UNREADABLE
    // The network, a session, or a peer server that answered badly.
    99,   // UNKNOWN_PACKET_FROM_CLIENT
    100,  // UNKNOWN_PACKET_FROM_SERVER
    101,  // UNEXPECTED_PACKET_FROM_CLIENT
    102,  // UNEXPECTED_PACKET_FROM_SERVER
    113,  // THERE_IS_NO_SESSION
    216,  // QUERY_WITH_SAME_ID_IS_ALREADY_RUNNING
    217,  // CLIENT_HAS_CONNECTED_TO_WRONG_PORT
    295,  // RECEIVED_EMPTY_DATA
    372,  // SESSION_NOT_FOUND
    373,  // SESSION_IS_LOCKED
    410,  // EXTERNAL_SERVER_IS_NOT_RESPONDING
    483,  // TOO_MANY_REDIRECTS
    530,  // CANNOT_CONNECT_RABBITMQ
    614,  // POSTGRESQL_CONNECTION_FAILURE
    665,  // CANNOT_CONNECT_NATS
    706,  // LIBSSH_ERROR
    751,  // ARROWFLIGHT_CONNECTION_FAILURE
    902,  // PROTOCOL_VERSION_MISMATCH
    1003, // SSH_EXCEPTION
    // Object storage and its caches. S3_ERROR and AZURE_BLOB_STORAGE_ERROR also
    // cover a rejected credential.
    499,  // S3_ERROR
    500,  // AZURE_BLOB_STORAGE_ERROR
    629,  // HTTP_RANGE_NOT_SATISFIABLE
    660,  // HDFS_ERROR
    693,  // AWS_ERROR
    707,  // GCP_ERROR
    711,  // FILECACHE_ACCESS_DENIED
    736,  // DATALAKE_DATABASE_ERROR
    747,  // FILECACHE_CANNOT_WRITE_THROUGH_CACHE_WITH_CONCURRENT_READS
    771,  // CACHE_CANNOT_WRITE_TO_CACHE_DISK
    900,  // DISTRIBUTED_CACHE_ERROR
    901,  // CANNOT_USE_DISTRIBUTED_CACHE
    903,  // DISTRIBUTED_CACHE_REGISTRY_SHUTDOWN
    905,  // DISTRIBUTED_CACHE_SERVER_IN_BACKOFF
    1008, // TEMPORARY_DATA_NOT_IN_CACHE
    1009, // S3_OBJECT_CHANGED_DURING_READ
    1015, // FILE_CHANGED_DURING_READ
    1021, // AZURE_OBJECT_CHANGED_DURING_READ
    // A quota or a workload limit.
    199, // UNKNOWN_QUOTA
    496, // QUOTA_REQUIRES_CLIENT_KEY
    674, // RESOURCE_NOT_FOUND
    776, // RESOURCE_LIMIT_EXCEEDED
    777, // MEMORY_RESERVATION_KILLED
    778, // MEMORY_RESERVATION_FAILED
    // A dictionary or an external store a materialized view or a default reads.
    156, // DICTIONARIES_WAS_NOT_LOADED
    281, // DICTIONARY_IS_EMPTY
    484, // INTERNAL_REDIS_ERROR
    // An operator fix: true of every row, and the same rows land once fixed.
    60,  // UNKNOWN_TABLE
    81,  // UNKNOWN_DATABASE
    115, // UNKNOWN_SETTING
    137, // UNKNOWN_ELEMENT_IN_CONFIG
    138, // EXCESSIVE_ELEMENT_IN_CONFIG
    139, // NO_ELEMENTS_IN_CONFIG
    164, // READONLY
    180, // THERE_IS_NO_PROFILE
    192, // UNKNOWN_USER
    193, // WRONG_PASSWORD
    194, // REQUIRED_PASSWORD
    195, // IP_ADDRESS_NOT_ALLOWED
    318, // INVALID_CONFIG_PARAMETER
    344, // SUPPORT_IS_DISABLED
    347, // CANNOT_LOAD_CONFIG
    392, // QUERY_IS_PROHIBITED
    452, // SETTING_CONSTRAINT_VIOLATION
    471, // INVALID_SETTING_VALUE
    472, // READONLY_SETTING
    478, // UNKNOWN_POLICY
    482, // DICTIONARY_ACCESS_DENIED
    492, // ACCESS_ENTITY_NOT_FOUND
    495, // ACCESS_STORAGE_READONLY
    497, // ACCESS_DENIED
    511, // UNKNOWN_ROLE
    512, // SET_NON_GRANTED_ROLE
    516, // AUTHENTICATION_FAILED
    523, // UNKNOWN_ROW_POLICY
    525, // INCORRECT_DISK_INDEX
    532, // LDAP_ERROR
    548, // UNKNOWN_VOLUME
    576, // KERBEROS_ERROR
    581, // TOO_LARGE_DISTRIBUTED_DEPTH
    620, // QUERY_NOT_ALLOWED
    669, // NAMED_COLLECTION_DOESNT_EXIST
    673, // RESOURCE_ACCESS_DENIED
    702, // CLIENT_INFO_DOES_NOT_MATCH
    720, // USER_EXPIRED
    763, // SESSION_REFUSED
    764, // DEDUPLICATION_IS_NOT_POSSIBLE
    767, // REQUIRED_SECOND_FACTOR
];

/// `TOO_MANY_PARTS`, which the server also raises for one INSERT spanning more
/// partitions than `max_partitions_per_insert_block`.
const TOO_MANY_PARTS: i32 = 252;

/// Whether `code` clears on its own.
#[cfg(feature = "tcp")]
pub(crate) fn is_transient(code: i32) -> bool {
    TRANSIENT.contains(&code)
}

/// Whether a command rejected with `code` may work later, unchanged.
pub(crate) fn is_retriable(code: i32) -> bool {
    TRANSIENT.contains(&code) || FIXABLE.contains(&code)
}

/// [`is_retriable`] for a rejection with the server's text. An INSERT over the
/// partition limit is rejected again until its rows are split, so that one
/// `TOO_MANY_PARTS` is not.
pub(crate) fn is_retriable_rejection(code: i32, text: &str) -> bool {
    is_retriable(code)
        && !(code == TOO_MANY_PARTS && text.contains("partitions for single INSERT block"))
}

/// The server code heading a `Code: N` body, the form upstream gives every HTTP
/// rejection. A `. DB::Exception: ...` message may follow it, or from an older
/// server `, e.displayText() = DB::Exception: ...`.
pub(crate) fn code_head(body: &str) -> Option<i32> {
    let rest = body.trim().strip_prefix("Code: ")?;
    rest.split(['.', ',']).next()?.trim().parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_code_is_on_one_list_once() {
        let all: Vec<i32> = TRANSIENT.iter().chain(FIXABLE).copied().collect();
        for (i, code) in all.iter().enumerate() {
            assert!(!all[..i].contains(code), "{code} is listed twice");
        }
    }

    /// A code lost from its list dead-letters good rows, or is no longer
    /// replayed, so the replayed ones are held to a second copy.
    #[cfg(feature = "tcp")]
    #[test]
    fn the_lists_hold_every_code_they_should() {
        #[rustfmt::skip]
        let replayed = [
            95, 96, 159, 173, 198, 201, 202, 203, 209, 210, 225, 236, 241, 242, 244, 252, 254, 279,
            285, 286, 289, 319, 364, 369, 384, 416, 439, 473, 529, 574, 659, 700, 733, 738, 745,
            749, 762, 904, 999,
        ];
        assert_eq!(TRANSIENT, replayed);
        assert!(replayed.into_iter().all(is_retriable));
        assert_eq!(FIXABLE.len(), 217);
        for code in [
            60, 74, 75, 76, 81, 192, 193, 194, 195, 218, 243, 394, 497, 499, 516, 735,
        ] {
            assert!(is_retriable(code) && !is_transient(code), "{code}");
        }
    }

    /// The codes a value in a row can raise, beside ones that look like the
    /// server's: a function's own limit, a file a row names, a bug one row trips.
    #[test]
    fn a_code_a_row_can_raise_is_not_retriable() {
        for code in [
            6, 10, 26, 27, 38, 41, 49, 53, 70, 72, 107, 117, 153, 160, 246, 290, 291, 321, 349,
            395, 407, 469, 632, 691, 1000, 1001, 1002, 12_345, -1, 0,
        ] {
            assert!(!is_retriable(code), "{code}");
        }
    }

    #[test]
    fn an_insert_over_too_many_partitions_is_not_retriable() {
        for (text, retriable) in [
            ("Too many parts (300) in all partitions in total", true),
            (
                "Too many partitions for single INSERT block (more than 100)",
                false,
            ),
        ] {
            assert_eq!(is_retriable_rejection(252, text), retriable, "{text}");
        }
    }

    #[test]
    fn the_head_of_a_body_is_a_whole_code() {
        for (body, code) in [
            ("Code: 117. DB::Exception: x", Some(117)),
            (" Code: 202 ", Some(202)),
            ("Code: -1", Some(-1)),
            ("Code: 252something", None),
            ("Code: 159, e.displayText() = DB::Exception: x", Some(159)),
            ("Code: ", None),
            ("code: 241", None),
            ("502 Bad Gateway", None),
            ("", None),
        ] {
            assert_eq!(code_head(body), code, "{body:?}");
        }
    }
}
