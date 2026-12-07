// Tiny blocking HTTP/1.1 client (plain HTTP, one request per connection). Enough to talk to an Iceberg
// REST catalog on localhost; no TLS, no redirects, no keep-alive.
#pragma once
#include <string>

namespace lake {

struct HttpResponse {
    int status = 0;
    std::string body;
};

// url: http://host:port/path
HttpResponse http_request(const std::string& method, const std::string& url, const std::string& body = "");

}  // namespace lake
