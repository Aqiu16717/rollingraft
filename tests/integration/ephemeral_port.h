/**
 * @file ephemeral_port.h
 * @brief Ephemeral port allocator for integration tests
 *
 * Binds ASIO acceptors to :0 and keeps them open until the entire batch
 * has been allocated.
 */

#pragma once

#include <string>
#include <vector>

#include <asio.hpp>

namespace rollingraft {

/**
 * Allocate a set of ephemeral TCP ports on 127.0.0.1.
 *
 * The acceptors reserve distinct ports within the batch. The reservations
 * are released when this function returns.
 *
 * @param count Number of ports to allocate
 * @return Vector of port numbers (e.g., {54321, 54322, 54323})
 */
inline std::vector<uint16_t> AllocateEphemeralPorts(size_t count) {
  std::vector<uint16_t> ports;
  ports.reserve(count);

  asio::io_context io;
  std::vector<asio::ip::tcp::acceptor> reservations;
  reservations.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    auto& acceptor = reservations.emplace_back(io);
    acceptor.open(asio::ip::tcp::v4());
    acceptor.set_option(asio::ip::tcp::acceptor::reuse_address(true));
    acceptor.bind(asio::ip::tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0));
    acceptor.listen();
    ports.push_back(acceptor.local_endpoint().port());
  }

  return ports;
}

/**
 * Format a vector of ports into "127.0.0.1:<port>" strings.
 */
inline std::vector<std::string> FormatAddrs(const std::vector<uint16_t>& ports) {
  std::vector<std::string> addrs;
  addrs.reserve(ports.size());
  for (uint16_t port : ports) {
    addrs.push_back("127.0.0.1:" + std::to_string(port));
  }
  return addrs;
}

}  // namespace rollingraft
