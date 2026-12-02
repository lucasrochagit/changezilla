// Package mariadb reads row changes (INSERT, UPDATE and DELETE) from the
// binlog of a MariaDB server and delivers each changed row, as an Event, to a
// function written by the user of the library.
//
// The consumer connects to the database as if it were a replica. The
// application that writes to the database does not need to change anything.
//
// The user of the library decides:
//
//   - which database to read from: host, port, user and password, plus the
//     ServerID the consumer presents as a replica (fixed by the user, or
//     random, the default);
//   - where to keep track of how far it has read: a store.PositionStore (the
//     default is a local file named after the consumer's Name);
//   - what to do with each event: routes registered with On, which bind a
//     table and an operation to a Handler;
//   - how to consume: in real time (Run) or from time to time (CatchUp).
//
// The library takes care of the rest: connecting, reading the binlog,
// building the events and saving progress at the end of each transaction.
//
// Delivery guarantee: at least once. After a crash, the same event may arrive
// again; use the event's ID to discard duplicates.
//
// Only MariaDB is supported. The step-by-step design of the library is in the
// docs/ folder of the repository.
package mariadb
