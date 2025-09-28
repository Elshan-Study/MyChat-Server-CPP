// chat_server_fixed.cpp
#include <iostream>
#include <string>
#include <thread>
#include <vector>
#include <map>
#include <mutex>
#include <atomic>
#include <algorithm>
#include <memory>
#include <sstream>

#include <nlohmann/json.hpp>
using json = nlohmann::json;

#ifdef _WIN32
  #define WIN32_LEAN_AND_MEAN
  #include <winsock2.h>
  #include <ws2tcpip.h>
  #pragma comment(lib,"Ws2_32.lib")
  using socklen_t = int;
#else
  #include <sys/types.h>
  #include <sys/socket.h>
  #include <arpa/inet.h>
  #include <netinet/in.h>
  #include <unistd.h>
  #include <fcntl.h>
  #define INVALID_SOCKET -1
  #define SOCKET_ERROR -1
  using SOCKET = int;
#endif

// Portable helpers -------------------------------------------------------
static void close_socket(SOCKET s) {
#ifdef _WIN32
    closesocket(s);
#else
    close(s);
#endif
}

static void init_sockets() {
#ifdef _WIN32
    WSADATA wsa;
    WSAStartup(MAKEWORD(2,2), &wsa);
#endif
}

static void cleanup_sockets() {
#ifdef _WIN32
    WSACleanup();
#endif
}

// read exactly n bytes into buffer; return number of bytes read or -1 on error/closed
static int read_exact(SOCKET s, void* buffer, int n) {
    char* p = (char*)buffer;
    int got = 0;
    while (got < n) {
        int r = recv(s, p + got, n - got, 0);
        if (r < 0) return -1;      // error
        if (r == 0) return 0;      // closed
        got += r;
    }
    return got;
}

// send all bytes; return true on success
static bool send_all(SOCKET s, const void* data, int len) {
    const char* p = (const char*)data;
    int sent = 0;
    while (sent < len) {
        int r = send(s, p + sent, len - sent, 0);
        if (r <= 0) return false;
        sent += r;
    }
    return true;
}

// Socket wrapper (simple)
enum class SockProtocol { TCP, UDP };

class Socket {
public:
    Socket(SockProtocol proto = SockProtocol::TCP) : proto_(proto) {
        sock_ = INVALID_SOCKET;
    }

    ~Socket() {
        Close();
    }

    bool Create() {
        int type = (proto_ == SockProtocol::TCP) ? SOCK_STREAM : SOCK_DGRAM;
        int af = AF_INET;
        sock_ = ::socket(af, type, 0);
        return sock_ != INVALID_SOCKET;
    }

    bool Bind(const std::string& ip, uint16_t port) {
        if (sock_ == INVALID_SOCKET) if (!Create()) return false;
        struct sockaddr_in addr;
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        addr.sin_addr.s_addr = inet_addr(ip.c_str());
        int res = bind(sock_, (struct sockaddr*)&addr, sizeof(addr));
        return res != SOCKET_ERROR;
    }

    bool Listen(int backlog = 32) {
        if (proto_ != SockProtocol::TCP) return false;
        if (sock_ == INVALID_SOCKET) return false;
        int res = listen(sock_, backlog);
        return res != SOCKET_ERROR;
    }

    std::unique_ptr<Socket> Accept(std::string* outRemote = nullptr) {
        if (sock_ == INVALID_SOCKET) return nullptr;
        struct sockaddr_in remote;
        socklen_t len = sizeof(remote);
        SOCKET ns = accept(sock_, (struct sockaddr*)&remote, &len);
        if (ns == INVALID_SOCKET) return nullptr;
        char buf[64] = {0};
        inet_ntop(AF_INET, &remote.sin_addr, buf, sizeof(buf));
        uint16_t port = ntohs(remote.sin_port);
        if (outRemote) {
            std::ostringstream ss;
            ss << buf << ":" << port;
            *outRemote = ss.str();
        }
        auto s = std::make_unique<Socket>(SockProtocol::TCP);
        s->sock_ = ns;
        return s;
    }

    bool Connect(const std::string& ip, uint16_t port) {
        if (sock_ == INVALID_SOCKET) if (!Create()) return false;
        struct sockaddr_in addr;
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        addr.sin_addr.s_addr = inet_addr(ip.c_str());
        int res = connect(sock_, (struct sockaddr*)&addr, sizeof(addr));
        return res != SOCKET_ERROR;
    }

    bool Send(const std::string& data) {
        if (sock_ == INVALID_SOCKET) return false;
        return send_all(sock_, data.data(), (int)data.size());
    }

    // Receive up to bufsize bytes; returns number read or -1 on error, 0 on closed
    int Receive(void* buffer, int bufsize) {
        if (sock_ == INVALID_SOCKET) return -1;
        int r = recv(sock_, (char*)buffer, bufsize, 0);
        return r;
    }

    void Close() {
        if (sock_ != INVALID_SOCKET) {
            close_socket(sock_);
            sock_ = INVALID_SOCKET;
        }
    }

    SOCKET native() const { return sock_; }

private:
    SockProtocol proto_;
    SOCKET sock_;
};

// Chat server implementation

struct ClientInfo {
    std::unique_ptr<Socket> socket;
    std::string username;
    std::string remote;
    std::thread th;
    std::atomic<bool> alive{true};
};

class ChatServer {
public:
    ChatServer(const std::string& ip, uint16_t port)
        : ip_(ip), port_(port), running_(false) {}

    bool Start() {
        init_sockets();

        listener_ = std::make_unique<Socket>(SockProtocol::TCP);
        if (!listener_->Create()) {
            std::cerr << "Failed to create listener socket\n";
            return false;
        }
        if (!listener_->Bind(ip_, port_)) {
            std::cerr << "Bind failed\n";
            return false;
        }
        if (!listener_->Listen(64)) {
            std::cerr << "Listen failed\n";
            return false;
        }

        running_ = true;
        acceptThread_ = std::thread([this]() { AcceptLoop(); });
        std::cout << "Server started on " << ip_ << ":" << port_ << std::endl;
        return true;
    }

    void Stop() {
        running_ = false;
        if (listener_) {
            listener_->Close();
        }
        if (acceptThread_.joinable()) acceptThread_.join();

        {
            std::lock_guard<std::mutex> lk(clientsMutex_);
            for (auto& kv : clients_) {
                kv.second->alive = false;
                try { kv.second->socket->Close(); } catch(...) {}
            }
        }

        {
            std::lock_guard<std::mutex> lk(clientsMutex_);
            clients_.clear();
        }

        cleanup_sockets();
    }

    ~ChatServer() { Stop(); }

private:
    void AcceptLoop() {
        while (running_) {
            try {
                std::string remote;
                auto clientSock = listener_->Accept(&remote);
                if (!clientSock) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(50));
                    continue;
                }

                auto info = std::make_shared<ClientInfo>();
                info->socket = std::move(clientSock);
                info->remote = remote;

                {
                    std::lock_guard<std::mutex> lk(clientsMutex_);
                    clients_[nextId_++] = info;
                }

                info->th = std::thread([this, info]() { HandleClient(info); });
                info->th.detach();

            } catch (const std::exception& ex) {
                std::cerr << "AcceptLoop exception: " << ex.what() << std::endl;
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
            }
        }
    }

    bool SendPacketToSocket(Socket* s, const std::string& jsonStr) {
        uint32_t len = (uint32_t)jsonStr.size();
        unsigned char header[4];
        header[0] = (unsigned char)(len & 0xFF);
        header[1] = (unsigned char)((len >> 8) & 0xFF);
        header[2] = (unsigned char)((len >> 16) & 0xFF);
        header[3] = (unsigned char)((len >> 24) & 0xFF);
        if (!s->Send(std::string((char*)header, 4))) return false;
        if (!s->Send(jsonStr)) return false;
        return true;
    }

    void BroadcastJson(const json& j) {
        std::string js = j.dump();
        std::vector<std::shared_ptr<ClientInfo>> snap;
        {
            std::lock_guard<std::mutex> lk(clientsMutex_);
            for (auto &kv : clients_) snap.push_back(kv.second);
        }
        for (auto &c : snap) {
            if (!c->alive) continue;
            bool ok = false;
            try {
                ok = SendPacketToSocket(c->socket.get(), js);
            } catch (...) { ok = false; }
            if (!ok) {
                c->alive = false;
                try { c->socket->Close(); } catch(...) {}
            }
        }
    }

    void BroadcastUserList() {
        json j;
        j["Type"] = "UserList";
        std::vector<std::string> users;
        {
            std::lock_guard<std::mutex> lk(clientsMutex_);
            for (auto &kv : clients_) {
                auto &c = kv.second;
                if (c->alive && !c->username.empty()) users.push_back(c->username);
            }
        }
        j["Users"] = users;
        BroadcastJson(j);
    }

    static bool read_packet_from_socket(Socket* s, std::string& outJson) {
        unsigned char header[4];
        int r = read_exact(s->native(), header, 4);
        if (r <= 0) return false;
        uint32_t len = (uint32_t)header[0] | ((uint32_t)header[1] << 8) | ((uint32_t)header[2] << 16) | ((uint32_t)header[3] << 24);
        if (len == 0 || len > 10 * 1024 * 1024) return false; // sanity
        std::string payload;
        payload.resize(len);
        int got = read_exact(s->native(), &payload[0], (int)len);
        if (got <= 0) return false;
        outJson = std::move(payload);
        return true;
    }

    void HandleClient(std::shared_ptr<ClientInfo> client) {
        try {
            std::cout << "Client connected: " << client->remote << std::endl;
            while (client->alive) {
                std::string jsonStr;
                bool ok = read_packet_from_socket(client->socket.get(), jsonStr);
                if (!ok) break;
                std::cout << "Received from " << client->remote << ": " << jsonStr << std::endl;

                json pkt;
                try {
                    pkt = json::parse(jsonStr);
                } catch (std::exception& ex) {
                    std::cerr << "JSON parse error: " << ex.what() << std::endl;
                    continue;
                }

                std::string type = pkt.value("Type", "");
                if (type == "Join") {
                    client->username = pkt.value("Username", "");
                    BroadcastUserList();

                    json sys;
                    sys["Type"] = "Message";
                    sys["Username"] = "System";
                    sys["Text"] = client->username + std::string(" joined the chat.");
                    BroadcastJson(sys);

                    std::cout << client->username << " joined." << std::endl;
                } else if (type == "Message") {
                    std::string text = pkt.value("Text", "");
                    json out;
                    out["Type"] = "Message";
                    out["Username"] = client->username;
                    out["Text"] = text;
                    BroadcastJson(out);
                    std::cout << "Broadcast message from " << client->username << ": " << text << std::endl;
                } else {
                    std::cout << "Unknown packet type: " << type << std::endl;
                }
            }
        } catch (std::exception& ex) {
            std::cerr << "Exception in HandleClient: " << ex.what() << std::endl;
        } catch (...) {
            std::cerr << "Unknown exception in HandleClient" << std::endl;
        }

        std::string leavingName = client->username;
        client->alive = false;
        try { client->socket->Close(); } catch(...) {}

        {
            std::lock_guard<std::mutex> lk(clientsMutex_);
            for (auto it = clients_.begin(); it != clients_.end();) {
                if (it->second == client) it = clients_.erase(it);
                else ++it;
            }
        }

        BroadcastUserList();
        if (!leavingName.empty()) {
            json sys;
            sys["Type"] = "Message";
            sys["Username"] = "System";
            sys["Text"] = leavingName + std::string(" left the chat.");
            BroadcastJson(sys);
            std::cout << leavingName << " left." << std::endl;
        } else {
            std::cout << "Client disconnected: " << client->remote << std::endl;
        }
    }

    std::string ip_;
    uint16_t port_;
    std::unique_ptr<Socket> listener_;
    std::atomic<bool> running_;
    std::thread acceptThread_;

    std::mutex clientsMutex_;
    std::map<int, std::shared_ptr<ClientInfo>> clients_;
    int nextId_ = 1;
};

int main(int argc, char** argv) {
    std::string ip = "0.0.0.0";
    uint16_t port = 7777;
    if (argc >= 2) ip = argv[1];
    if (argc >= 3) port = static_cast<uint16_t>(std::stoi(argv[2]));

    ChatServer server(ip, port);
    if (!server.Start()) {
        std::cerr << "Failed to start server\n";
        return 1;
    }

    std::cout << "Press Enter to stop server..." << std::endl;
    std::string dummy;
    std::getline(std::cin, dummy);

    server.Stop();
    std::cout << "Server stopped." << std::endl;
    return 0;
}
