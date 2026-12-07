#include "http.hpp"

#include <netdb.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cstring>

#include "util.hpp"

namespace lake {

HttpResponse http_request(const std::string& method, const std::string& url, const std::string& body) {
    if (url.rfind("http://", 0) != 0) throw LakeError("http: only http:// URLs: " + url);
    std::string rest = url.substr(7);
    size_t slash = rest.find('/');
    std::string hostport = rest.substr(0, slash), path = slash == std::string::npos ? "/" : rest.substr(slash);
    std::string host = hostport, port = "80";
    if (size_t c = hostport.find(':'); c != std::string::npos) {
        host = hostport.substr(0, c);
        port = hostport.substr(c + 1);
    }
    addrinfo hints{}, *ai = nullptr;
    hints.ai_socktype = SOCK_STREAM;
    if (getaddrinfo(host.c_str(), port.c_str(), &hints, &ai) != 0) throw LakeError("http: resolve " + host);
    int fd = -1;
    for (addrinfo* p = ai; p; p = p->ai_next) {
        fd = ::socket(p->ai_family, p->ai_socktype, p->ai_protocol);
        if (fd < 0) continue;
        if (::connect(fd, p->ai_addr, p->ai_addrlen) == 0) break;
        ::close(fd);
        fd = -1;
    }
    freeaddrinfo(ai);
    if (fd < 0) throw LakeError("http: connect " + hostport);

    std::string req = method + " " + path + " HTTP/1.1\r\nHost: " + hostport +
                      "\r\nConnection: close\r\nAccept: application/json\r\n";
    if (!body.empty() || method == "POST")
        req += "Content-Type: application/json\r\nContent-Length: " + std::to_string(body.size()) + "\r\n";
    req += "\r\n" + body;
    for (size_t off = 0; off < req.size();) {
        ssize_t n = ::send(fd, req.data() + off, req.size() - off, MSG_NOSIGNAL);
        if (n <= 0) { ::close(fd); throw LakeError("http: send failed"); }
        off += size_t(n);
    }
    std::string resp;
    char buf[16384];
    while (true) {
        ssize_t n = ::recv(fd, buf, sizeof buf, 0);
        if (n < 0) { ::close(fd); throw LakeError("http: recv failed"); }
        if (n == 0) break;
        resp.append(buf, size_t(n));
    }
    ::close(fd);

    size_t hdr_end = resp.find("\r\n\r\n");
    if (resp.rfind("HTTP/1.", 0) != 0 || hdr_end == std::string::npos) throw LakeError("http: bad response");
    HttpResponse r;
    r.status = std::stoi(resp.substr(9, 3));
    std::string headers = resp.substr(0, hdr_end);
    for (auto& c : headers) c = char(std::tolower(static_cast<unsigned char>(c)));
    std::string raw = resp.substr(hdr_end + 4);
    if (headers.find("transfer-encoding: chunked") != std::string::npos) {
        size_t p = 0;
        while (p < raw.size()) {
            size_t eol = raw.find("\r\n", p);
            if (eol == std::string::npos) break;
            size_t n = std::stoul(raw.substr(p, eol - p), nullptr, 16);
            if (n == 0) break;
            r.body.append(raw, eol + 2, n);
            p = eol + 2 + n + 2;
        }
    } else {
        r.body = std::move(raw);
    }
    return r;
}

}  // namespace lake
