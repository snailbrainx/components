// Copyright (C) 2026 The Xaya developers
// Distributed under the MIT software license, see the accompanying
// file COPYING or http://www.opensource.org/licenses/mit-license.php.

/* Template implementation for archival.hpp.  */

namespace xaya
{

template <>
  Archival::Insertion& Archival::Insertion::Set<std::string> (
      const std::string& name, const std::string& value);

template <>
  Archival::Insertion& Archival::Insertion::Set<const char*> (
      const std::string& name, const char* const& value);

template <>
  Archival::Insertion& Archival::Insertion::Set<int64_t> (
      const std::string& name, const int64_t& value);

template <>
  Archival::Insertion& Archival::Insertion::Set<std::uint64_t> (
      const std::string& name, const std::uint64_t& value);

template <>
  Archival::Insertion& Archival::Insertion::Set<bool> (
      const std::string& name, const bool& value);

template <>
  Archival::Insertion& Archival::Insertion::Set<int> (
      const std::string& name, const int& value);

template <>
  Archival::Insertion& Archival::Insertion::Set<unsigned> (
      const std::string& name, const unsigned& value);

template <std::size_t N>
  Archival::Insertion& Archival::Insertion::Set (
      const std::string& name, const char (&value)[N])
{
  return Set<std::string> (name, std::string (value));
}

} // namespace xaya
