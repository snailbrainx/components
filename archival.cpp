// Copyright (C) 2026 The Xaya developers
// Distributed under the MIT software license, see the accompanying
// file COPYING or http://www.opensource.org/licenses/mit-license.php.

#include "archival.hpp"

#include <mypp/error.hpp>
#include <mypp/url.hpp>

#include <glog/logging.h>

#include <sstream>
#include <utility>
#include <vector>

namespace xaya
{

namespace
{

/**
 * Generic schema managed by the library itself.  Application-specific tables
 * are created by the concrete subclass in SetupSchema.
 */
constexpr const char* GENERIC_SCHEMA = R"(
  CREATE TABLE IF NOT EXISTS `blocks` (
    `height` BIGINT NOT NULL PRIMARY KEY,
    `date` BIGINT NULL,
    `hash` TINYBLOB NOT NULL,
    `last_id` BIGINT NOT NULL,
    INDEX `blocks_by_date` (`date`)
  )
)";

} // anonymous namespace

/* ************************************************************************** */

Archival::Archival (const std::string& url)
{
  mypp::UrlParser parser;
  parser.Parse (url);

  CHECK (!parser.HasTable ()) << "No table should be passed for archival DB";

  if (parser.HasOption ("ssl-cert"))
    {
      LOG (INFO) << "Using client certificate for MySQL connection";
      ownedDb.UseClientCertificate (parser.GetOption ("ssl-ca"),
                                    parser.GetOption ("ssl-cert"),
                                    parser.GetOption ("ssl-key"));
    }

  ownedDb.Connect (parser.GetHost (), parser.GetPort (),
                   parser.GetUser (), parser.GetPassword (),
                   parser.GetDatabase ());
  db = &ownedDb;

  SetupGenericSchema ();
}

Archival::Archival (mypp::Connection& d)
  : db(&d)
{
  SetupGenericSchema ();
}

Archival::~Archival ()
{
  if (db == nullptr)
    return;

  if (transaction)
    try
      {
        AbortTransaction ();
      }
    catch (...)
      {
        /* We just try to abort, and if an issue occurs, ignore it so that
           we do not mess up destruction.  */
      }
}

void
Archival::Initialise ()
{
  CHECK (db != nullptr) << "Archival has no database connection";
  CHECK (!initialised) << "Archival has already been initialised";

  SetupSchema (*db);
  tables = GetTables ();
  initialised = true;
}

void
Archival::SetupGenericSchema ()
{
  CHECK (db != nullptr);
  db->Execute (GENERIC_SCHEMA);
}

void
Archival::AddTestTable ()
{
  LOG (WARNING) << "Adding test table to archival database";
  if (db != nullptr)
    db->Execute (R"(
      CREATE TABLE IF NOT EXISTS `test` (
        `id` BIGINT NOT NULL PRIMARY KEY,
        `height` BIGINT NOT NULL,
        `number` BIGINT NOT NULL,
        `text` VARCHAR(64) NOT NULL,
        `blob` BLOB NULL,
        `nullable` BIGINT NULL,
        INDEX `test_by_height` (`height`)
      )
    )");
  testTable = true;
}

void
Archival::ParseBlockData (const Json::Value& block, xaya::uint256& parent)
{
  CHECK (block.isObject ()) << "Invalid block data: " << block;

  const auto& heightVal = block["height"];
  CHECK (heightVal.isUInt64 ()) << "Invalid block data: " << block;
  height = heightVal.asUInt64 ();

  const auto& hashVal = block["hash"];
  CHECK (hashVal.isString ()) << "Invalid block data: " << block;
  CHECK (hash.FromHex (hashVal.asString ())) << "Invalid block data: " << block;

  const auto& tsVal = block["timestamp"];
  if (tsVal.isNull ())
    timestamp = 0;
  else
    {
      CHECK (tsVal.isUInt64 ()) << "Invalid block data: " << block;
      timestamp = tsVal.asUInt64 ();
    }

  const auto& parentVal = block["parent"];
  if (parentVal.isNull ())
    parent.SetNull ();
  else
    {
      CHECK (parentVal.isString ()) << "Invalid block data: " << block;
      CHECK (parent.FromHex (parentVal.asString ()))
          << "Invalid block data: " << block;
    }
}

void
Archival::RemoveBlocksFromHeight (const uint64_t h)
{
  CHECK (db != nullptr) << "Archival has no database connection";

  auto& stmt = Prepare (1, R"(
    DELETE FROM `blocks`
      WHERE `height` >= ?
  )");
  stmt.Bind<int64_t> (0, h);
  stmt.Execute ();
}

void
Archival::RemoveFromId (const IdT id)
{
  CHECK (db != nullptr) << "Archival has no database connection";

  std::set<std::string> allTables = tables;
  if (testTable)
    allTables.insert ("test");

  for (const auto& t : allTables)
    {
      auto& stmt = Prepare (1, R"(
        DELETE FROM `)" + t + R"(`
          WHERE `id` >= ?
      )");
      stmt.Bind<int64_t> (0, id);
      stmt.Execute ();
    }
}

Archival::IdT
Archival::NextId ()
{
  CHECK (db == nullptr || active) << "No transaction is active";
  return ++lastId;
}

mypp::Statement&
Archival::Prepare (const unsigned numParams, const std::string& sql)
{
  CHECK (db != nullptr) << "Archival has no database connection";
  std::lock_guard lock(mutPrepared);

  const auto mit = prepared.find (sql);
  if (mit != prepared.end ())
    {
      mit->second->Reset ();
      return *mit->second;
    }

  auto stmt = std::make_unique<mypp::Statement> (**db);
  stmt->Prepare (numParams, sql);
  auto& res = *stmt;
  prepared.emplace (sql, std::move (stmt));

  return res;
}

void
Archival::BeginTransaction ()
{
  CHECK (db != nullptr) << "Archival has no database connection";
  CHECK (initialised) << "Archival has not been initialised";
  CHECK (!transaction) << "There is already an active transaction";

  db->Execute ("START TRANSACTION");
  transaction = true;
}

void
Archival::CommitTransaction ()
{
  CHECK (db != nullptr) << "Archival has no database connection";
  CHECK (transaction) << "No transaction is active";
  CHECK (!active) << "The current block update is not yet finished";

  db->Execute ("COMMIT");
  transaction = false;
  lastBlock.reset ();
}

void
Archival::AbortTransaction ()
{
  CHECK (db != nullptr) << "Archival has no database connection";

  /* An exception in BeginTransaction (e.g. a failed START TRANSACTION) can
     cause the caller's cleanup to invoke this even though no transaction
     was actually started.  Treat that as a safe no-op.  */
  if (!transaction)
    {
      active = false;
      return;
    }

  transaction = false;
  /* By rolling back the database transaction, we effectively also
     cancelled the current block update operation, if there was one.  */
  active = false;
  lastBlock.reset ();

  LOG (WARNING) << "Aborting still active MySQL transaction";
  try
    {
      db->Execute ("ROLLBACK");
    }
  catch (const mypp::Error& exc)
    {
      /* We ignore a potential MySQL error to not mess up the destruction
         sequence further.  */
      LOG (ERROR) << "Error rolling back MySQL: " << exc.what ();
    }
}

void
Archival::Clear ()
{
  CHECK (db != nullptr) << "Archival has no database connection";
  CHECK (initialised) << "Archival has not been initialised";

  LOG (INFO) << "Resetting the archival database...";

  std::set<std::string> allTables = tables;
  allTables.insert ("blocks");
  if (testTable)
    allTables.insert ("test");

  for (const auto& t : allTables)
    db->Execute ("TRUNCATE `" + t + "`");
}

void
Archival::UndoBlock (const Json::Value& data)
{
  CHECK (db != nullptr) << "Archival has no database connection";
  CHECK (transaction) << "No transaction is active";
  CHECK (!active) << "The current block update is not yet finished";

  lastBlock.reset ();

  xaya::uint256 parent;
  ParseBlockData (data, parent);

  /* Get the previous block's last ID to remove from there, and also
     verify that the block hash matches what we have in the database.  */
  auto& stmt = Prepare (1, R"(
    SELECT `height`, `hash`, `last_id`
      FROM `blocks`
      WHERE `height` < ?
      ORDER BY `height` DESC
      LIMIT 1
  )");
  stmt.Bind<int64_t> (0, height);
  stmt.Query ();

  if (stmt.Fetch ())
    {
      CHECK_EQ (stmt.Get<int64_t> ("height") + 1, height)
          << "Blocks missing in archive compared to GSP";
      CHECK_EQ (stmt.GetBlob ("hash"), parent.GetBinaryString ())
          << "Previous block in archive does not match GSP";
      RemoveFromId (stmt.Get<int64_t> ("last_id") + 1);
    }
  else
    {
      /* No blocks at all, we removed the game's genesis block, and just
         clear the database completely.  */
      RemoveFromId (0);
    }

  RemoveBlocksFromHeight (height);
}

void
Archival::InitialBlock (const Json::Value& data)
{
  CHECK (db != nullptr) << "Archival has no database connection";
  CHECK (transaction) << "No transaction is active";
  CHECK (!active) << "The current block update is not yet finished";

  active = true;

  xaya::uint256 parent;
  ParseBlockData (data, parent);

  RemoveBlocksFromHeight (0);
  RemoveFromId (0);

  lastId = 0;
}

void
Archival::StartBlock (const Json::Value& data)
{
  CHECK (db != nullptr) << "Archival has no database connection";
  CHECK (transaction) << "No transaction is active";
  CHECK (!active) << "The current block update is not yet finished";

  active = true;

  xaya::uint256 parent;
  ParseBlockData (data, parent);
  CHECK (!parent.IsNull ())
      << "No parent hash provided for processing block forward";

  /* In the most common case, this is called for attaching a new block
     on top of the existing best block.  If we finished that block in the
     current transaction, we know already that it fits (and lastId is still
     its last_id).  Otherwise we look at the last block in the database and
     check whether it fits.  */
  if (lastBlock == std::make_pair (height - 1, parent))
    return;

  auto* stmt = &Prepare (0, R"(
    SELECT `height`, `hash`, `last_id`
      FROM `blocks`
      ORDER BY `height` DESC
      LIMIT 1
  )");
  stmt->Query ();

  CHECK (stmt->Fetch ()) << "No previous block in archival storage";

  bool needPruneFuture = false;
  if (stmt->Get<int64_t> ("height") + 1 > static_cast<int64_t> (height))
    {
      stmt = &Prepare (1, R"(
        SELECT `height`, `hash`, `last_id`
          FROM `blocks`
          WHERE `height` >= ? - 1
          ORDER BY `height` ASC
          LIMIT 1
      )");
      stmt->Bind<int64_t> (0, height);
      stmt->Query ();

      CHECK (stmt->Fetch ())
          << "No matching previous block in archival storage";
      needPruneFuture = true;
    }

  CHECK_EQ (stmt->Get<int64_t> ("height") + 1, height)
      << "Blocks missing in archive compared to GSP";
  CHECK_EQ (stmt->GetBlob ("hash"), parent.GetBinaryString ())
      << "Previous block in archive does not match GSP";
  lastId = stmt->Get<int64_t> ("last_id");

  if (needPruneFuture)
    {
      RemoveBlocksFromHeight (height);
      RemoveFromId (lastId + 1);
    }
}

void
Archival::FinishBlock ()
{
  CHECK (db != nullptr) << "Archival has no database connection";
  CHECK (active) << "There is no active block update";

  auto& stmt = Prepare (4, R"(
    INSERT INTO `blocks`
      (`height`, `date`, `hash`, `last_id`)
      VALUES (?, ?, ?, ?)
  )");
  stmt.Bind<int64_t> (0, height);
  if (timestamp != 0)
    stmt.Bind<int64_t> (1, timestamp);
  stmt.BindBlob (2, hash.GetBinaryString ());
  stmt.Bind<int64_t> (3, lastId);
  stmt.Execute ();

  lastBlock = std::make_pair (height, hash);
  active = false;
}

std::unique_ptr<Coprocessor::Block>
Archival::ForBlock (const Json::Value& blockData, const Op op)
{
  CHECK (initialised) << "Archival has not been initialised";
  return std::unique_ptr<Coprocessor::Block> (new Block (blockData, op, *this));
}

Archival::Insertion
Archival::CreateInsertion (const std::string& table)
{
  CHECK (db != nullptr) << "Archival has no database connection";
  CHECK (active) << "No transaction is active";

  /* The test table is always allowed here, even if not explicitly added to
     the application schema.  */
  CHECK (table == "test" || tables.count (table) > 0)
      << table << " is not a valid insertion table";

  const IdT id = NextId ();
  Insertion ins(*this, table, id);
  ins.Set ("id", id);
  ins.Set ("height", height);

  return ins;
}

/* ************************************************************************** */

void
Archival::Block::Start ()
{
  const Op op = GetOperation ();
  switch (op)
    {
    case Op::INITIALISATION:
      arx.InitialBlock (GetBlockData ());
      break;
    case Op::FORWARD:
      arx.StartBlock (GetBlockData ());
      break;
    case Op::BACKWARD:
      arx.UndoBlock (GetBlockData ());
      break;
    default:
      LOG (FATAL) << "Unexpected coproc operation: " << static_cast<int> (op);
    }
}

void
Archival::Block::Finish ()
{
  if (GetOperation () != Op::BACKWARD)
    arx.FinishBlock ();
}

Archival::Insertion
Archival::Block::Insert (const std::string& table)
{
  return arx.CreateInsertion (table);
}

/* ************************************************************************** */

Archival::Insertion::Insertion (Insertion&& old)
{
  *this = std::move (old);
}

Archival::Insertion
Archival::Insertion::Dummy (const std::string& table)
{
  return Insertion (table);
}

Archival::Insertion::~Insertion ()
{
  if (dummy)
    return;
  CHECK (arx->db != nullptr);

  try
    {
      std::ostringstream sql;
      sql << "INSERT INTO `" << table << "` (";

      std::vector<std::string> allColumns;
      for (const auto& entry : stringFields)
        allColumns.push_back (entry.first);
      for (const auto& entry : intFields)
        allColumns.push_back (entry.first);

      bool first = true;
      for (const auto& col : allColumns)
        {
          if (first)
            first = false;
          else
            sql << ", ";
          sql << "`" << col << "`";
        }

      sql << ") VALUES (";
      for (unsigned i = 0; i < stringFields.size () + intFields.size (); ++i)
        {
          if (i > 0)
            sql << ", ";
          sql << "?";
        }
      sql << ")";

      auto& stmt = arx->Prepare (stringFields.size () + intFields.size (),
                                 sql.str ());
      unsigned param = 0;
      for (const auto& entry : stringFields)
        stmt.Bind (param++, entry.second);
      for (const auto& entry : intFields)
        stmt.Bind (param++, entry.second);
      stmt.Execute ();
    }
  catch (const mypp::Error& exc)
    {
      /* We must not throw an exception out of a destructor, as that could
         terminate the process during stack unwinding.  But we also must not
         silently ignore a failed insertion, as that would make the archival
         database inconsistent with the game state.  */
      LOG (FATAL)
          << "Failed to insert into archival table `" << table
          << "` (id " << id << ", height " << arx->height
          << "): " << exc.what ();
    }
}

Archival::Insertion&
Archival::Insertion::operator= (Insertion&& old)
{
  if (!dummy)
    Reset ();

  dummy = old.dummy;
  arx = old.arx;
  table = std::move (old.table);
  id = old.id;
  stringFields = std::move (old.stringFields);
  intFields = std::move (old.intFields);

  old.dummy = true;

  return *this;
}

void
Archival::Insertion::Reset ()
{
  auto ins = std::move (*this);
  /* ins goes out of scope and is destructed.  */
}

/* ************************************************************************** */

template <>
  Archival::Insertion&
  Archival::Insertion::Set<std::string> (const std::string& name,
                                         const std::string& value)
{
  stringFields[name] = value;
  return *this;
}

template <>
  Archival::Insertion&
  Archival::Insertion::Set<const char*> (const std::string& name,
                                         const char* const& value)
{
  return Set<std::string> (name, value);
}

template <>
  Archival::Insertion&
  Archival::Insertion::Set<int64_t> (const std::string& name,
                                     const int64_t& value)
{
  intFields[name] = value;
  return *this;
}

template <>
  Archival::Insertion&
  Archival::Insertion::Set<std::uint64_t> (const std::string& name,
                                           const std::uint64_t& value)
{
  return Set<int64_t> (name, static_cast<int64_t> (value));
}

template <>
  Archival::Insertion&
  Archival::Insertion::Set<bool> (const std::string& name, const bool& value)
{
  return Set<int64_t> (name, static_cast<int64_t> (value));
}

template <>
  Archival::Insertion&
  Archival::Insertion::Set<int> (const std::string& name, const int& value)
{
  return Set<int64_t> (name, static_cast<int64_t> (value));
}

template <>
  Archival::Insertion&
  Archival::Insertion::Set<unsigned> (const std::string& name,
                                      const unsigned& value)
{
  return Set<int64_t> (name, static_cast<int64_t> (value));
}

/* ************************************************************************** */

} // namespace xaya
