// Copyright (C) 2026 The Xaya developers
// Distributed under the MIT software license, see the accompanying
// file COPYING or http://www.opensource.org/licenses/mit-license.php.

#ifndef XAYA_ARCHIVAL_HPP
#define XAYA_ARCHIVAL_HPP

#include <xayagame/coprocessor.hpp>
#include <xayautil/uint256.hpp>

#include <mypp/connection.hpp>
#include <mypp/statement.hpp>

#include <json/json.h>

#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace xaya
{

/**
 * Coprocessor that maintains an archival database.  This requires a MariaDB
 * server (and does not work with MySQL), as rows are inserted with batch
 * parameter binding.
 *
 * Application-specific schema setup and the set of valid insertion tables
 * are supplied by a concrete subclass.  The generic block table is managed
 * by this class itself.  The instance must be the only writer of the
 * archival database.
 *
 * Rows are queued and written in batches, at the latest when the transaction
 * is committed.  Inside a transaction, they are not necessarily written in
 * the order in which they were inserted, so the tables must not have foreign
 * keys or triggers depending on that.  A column must always be set with the
 * same type (string or integer) in the rows of a table.
 */
class Archival : public Coprocessor
{

public:

  /** Type used for auto-generated archival IDs.  */
  using IdT = std::uint64_t;

  class Block;
  class Insertion;

private:

  /** The owned database connection, if this instance owns one.  */
  mypp::Connection ownedDb;

  /**
   * The underlying database handle.  This points either to ownedDb or to a
   * connection borrowed from the caller.
   */
  mypp::Connection* db = nullptr;

  /** A very simple cache of prepared statements that can be reused.  */
  std::map<std::string, std::unique_ptr<mypp::Statement>> prepared;

  /**
   * Lock for the prepared-statement map.  In owned-connection mode, a single
   * background writer thread executes queued batch INSERTs while the single
   * producer thread runs all other operations (transaction control, reads,
   * deletes) only after draining or discarding the writer, so the underlying
   * connection is never used concurrently.  Owned instances start a worker
   * thread and must not be used across fork() without exec().
   */
  std::mutex mutPrepared;

  /**
   * Set to true once Initialise() has been called.
   */
  bool initialised = false;

  /**
   * Set to true while an atomic database transaction has been started
   * and not yet committed or aborted.
   */
  bool transaction = false;

  /**
   * Set to true while we are in a started transaction for adding stuff
   * (i.e. processing a block forward or initialising state).
   */
  bool active = false;

  /** The height of the block being processed (while active).  */
  uint64_t height;
  /** The hash of the block being processed.  */
  uint256 hash;
  /** Time timestamp of the block being processed.  */
  uint64_t timestamp;

  /** The last auto-generated ID given out.  */
  IdT lastId = 0;

  /**
   * Height and hash of the block finished last in the current transaction,
   * if it is still the best block.  The next block can then be attached
   * without reading it from the database.
   */
  std::optional<std::pair<uint64_t, uint256>> lastBlock;

  /** The values of one column in the rows queued for a table.  */
  template <typename T>
    struct PendingColumn
  {
    /** The value in each row (a placeholder where the column is not set).  */
    std::vector<T> values;
    /**
     * For each row, whether the column is not set.  It then gets its default
     * value, as if it was left out in an INSERT of just that row.
     */
    std::vector<bool> unset;

    /**
     * Extends the column to the given number of rows, where it is not set
     * in the new ones.
     */
    void
    Pad (const size_t num)
    {
      values.resize (num);
      unset.resize (num, true);
    }
  };

  /**
   * The rows queued for one table.  The vectors of a column can be shorter
   * than the number of rows, if it is not set in the last ones.
   */
  struct PendingRows
  {
    /** The number of rows.  */
    size_t num = 0;
    /** The string columns set in at least one row, by name.  */
    std::map<std::string, PendingColumn<std::string>> strings;
    /** The integer columns set in at least one row, by name.  */
    std::map<std::string, PendingColumn<int64_t>> ints;
  };

  /** Rows of the current transaction that are not yet written, by table.  */
  std::map<std::string, PendingRows> pendingRows;

  /** Queued batch for the background writer thread (owned-connection mode).  */
  struct QueuedBatch
  {
    std::string table;
    PendingRows rows;
  };

  std::mutex mutWriter;
  std::condition_variable cvWriter;
  std::condition_variable cvSpace;
  std::deque<QueuedBatch> writeQueue;
  bool writerStop = false;
  bool writerActive = false;
  std::thread writerThread;

  void StartWriterThread ();
  void StopWriterThread ();
  void WriterLoop ();
  void EnqueuePendingTable (const std::string& table, PendingRows&& rows);
  void DrainWriter ();
  void DiscardQueuedWrites ();

  /** Set to true if the "test" table has been added.  */
  bool testTable = false;

  /** The application-specific tables that may be used for insertion.  */
  std::set<std::string> tables;

  /**
   * Sets up the generic archival schema.
   */
  void SetupGenericSchema ();

  /**
   * Parses the JSON block data into the member fields height, hash, timestamp.
   * Also returns the parent hash (which is not a member field).
   */
  void ParseBlockData (const Json::Value& block, xaya::uint256& parent);

  /**
   * Removes entries in the blocks table with height >= the given value.
   */
  void RemoveBlocksFromHeight (uint64_t height);

  /**
   * Removes all entries in all data tables with an id >= than the given
   * value, not explicitly part of a transaction.  This is used to "undo" the
   * latest blocks.
   */
  void RemoveFromId (IdT id);

  /**
   * Returns a new ID to use for entity rows, incrementing the series.
   */
  IdT NextId ();

  /**
   * Returns a (potentially reused) prepared statement for the given SQL.
   */
  mypp::Statement& Prepare (unsigned numParams, const std::string& sql);

  /**
   * Queues a row with the given column values for insertion into a table.
   */
  void QueueRow (const std::string& table,
                 const std::map<std::string, std::string>& stringFields,
                 const std::map<std::string, int64_t>& intFields);

  /**
   * Writes the queued rows for one table to the database.
   */
  void WritePendingTable (const std::string& table, PendingRows& rows);

  /**
   * Writes all queued rows to the database.  This must be done before rows
   * are read or deleted, and before committing.
   */
  void WritePending ();

  /**
   * Rolls back the given block.  This is a one-off operation and does not
   * start an "active" block update.
   */
  void UndoBlock (const Json::Value& data);

  /**
   * Starts a transaction for processing the initial block.
   */
  void InitialBlock (const Json::Value& data);

  /**
   * Starts a transaction processing the given block forward.
   */
  void StartBlock (const Json::Value& data);

  /**
   * Finishes updates for the current block.
   */
  void FinishBlock ();

  /**
   * Creates a new insertion into the given archival table.
   */
  Insertion CreateInsertion (const std::string& table);

  void BeginTransaction () override;
  void CommitTransaction () override;
  void AbortTransaction () override;
  void Clear () override;
  std::unique_ptr<Coprocessor::Block> ForBlock (
      const Json::Value& blockData, Op op) override;

protected:

  /**
   * Constructs the instance using an already existing connection.  The
   * connection is not owned by this instance and must outlive it.
   */
  explicit Archival (mypp::Connection& d);

  /**
   * Sets up the application schema and reads the valid insertion tables.
   * This must be called by the concrete subclass constructor after its
   * overrides are active.
   */
  void Initialise ();

  /**
   * Returns the application-specific set of valid insertion tables.
   */
  virtual std::set<std::string> GetTables () const = 0;

  /**
   * Sets up the application-specific database tables.  The generic blocks
   * table is set up separately by this class.
   */
  virtual void SetupSchema (mypp::Connection& db) = 0;

  /**
   * Adds the special test table for unit testing.
   */
  void AddTestTable ();

public:

  /**
   * Constructs the instance and establishes a MySQL connection to the
   * provided URL.
   */
  explicit Archival (const std::string& url);

  /**
   * When there is an active transaction that has not been committed yet,
   * this aborts it.
   */
  ~Archival () override;

  Archival (const Archival&) = delete;
  void operator= (const Archival&) = delete;

};

/**
 * A currently active insertion into an archival table.  This instance is
 * returned temporarily from Block::Insert, fields can be set on it, and
 * when it gets destructed, the row is queued to be written to the database.
 * This must happen before the block is finished.
 */
class Archival::Insertion
{

private:

  /**
   * Set to true if this is a "dummy" instance that should not do actual
   * insertions in the end.  Also set on statements that have been moved out.
   */
  bool dummy = true;

  /**
   * The underlying Archival instance, with the "db" connection as well.
   * This is null for dummy insertions.
   */
  Archival* arx;

  /** The table name to insert into.  */
  std::string table;

  /** The ID of the entity being inserted.  */
  IdT id;

  /** All string-valued fields that have been set.  */
  std::map<std::string, std::string> stringFields;

  /** All int-valued fields that have been set.  */
  std::map<std::string, int64_t> intFields;

  /**
   * Constructs the instance, this is used by Archival::CreateInsertion.
   */
  explicit Insertion (Archival& a, const std::string& t, const IdT i)
    : dummy(false), arx(&a), table(t), id(i)
  {}

  /**
   * Constructs a dummy instance without an associated Archival.
   */
  explicit Insertion (const std::string& t)
    : dummy(true), arx(nullptr), table(t), id(0)
  {}

  friend class Archival;

public:

  Insertion (const Insertion&) = delete;
  void operator= (const Insertion&) = delete;

  Insertion (Insertion&&);
  Insertion& operator= (Insertion&& o);

  /**
   * Creates a self-contained no-op insertion.
   */
  static Insertion Dummy (const std::string& table);

  /**
   * Finishes the insertion by queueing the row to be written.
   */
  ~Insertion ();

  /**
   * Resets / clears the instance, i.e. finishes the contained insertion,
   * as if it was being moved out.
   */
  void Reset ();

  /**
   * Sets a field with a supported type.
   */
  template <typename T>
    Insertion& Set (const std::string& name, const T& value);

  /**
   * Convenience overload for string literals.
   */
  template <size_t N>
    Insertion& Set (const std::string& name, const char (&value)[N]);

  /**
   * Returns the ID of the entity being inserted.
   */
  IdT
  GetId () const
  {
    return id;
  }

};

/**
 * The block processor for one block.  Its main public method is Insert.
 */
class Archival::Block : public Coprocessor::Block
{

private:

  /** The underlying Archival instance from the parent coprocessor.  */
  Archival& arx;

  void Start () override;
  void Finish () override;

  /**
   * Constructs the instance, this is used by Archival::ForBlock.
   */
  explicit Block (const Json::Value& d, const Op o, Archival& a)
    : Coprocessor::Block (d, o), arx(a)
  {}

  friend class Archival;

public:

  /**
   * Starts a new insertion into the archival database.
   */
  Insertion Insert (const std::string& table);

};

} // namespace xaya

#include "archival.tpp"

#endif // XAYA_ARCHIVAL_HPP
