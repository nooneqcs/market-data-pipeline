#include <cstdio>
#include <cstring>
#include <cstdlib>
#include <librdkafka/rdkafka.h>
#include "ThostFtdcMdApi.h"

static rd_kafka_t* g_rk = nullptr;

class MdSpi : public CThostFtdcMdSpi {
public:
    explicit MdSpi(CThostFtdcMdApi* api) : api_(api) {}

    void OnFrontConnected() override {
        std::puts("[connected] login...");
        CThostFtdcReqUserLoginField req{};
        std::strncpy(req.BrokerID, "9999", sizeof req.BrokerID);
        const char* u = std::getenv("SIMNOW_USER"); if (!u) u = "";
        const char* p = std::getenv("SIMNOW_PASS"); if (!p) p = "";
        std::strncpy(req.UserID, u, sizeof req.UserID);
        std::strncpy(req.Password, p, sizeof req.Password);
        api_->ReqUserLogin(&req, ++reqid_);
    }

    void OnRspUserLogin(CThostFtdcRspUserLoginField*,
                        CThostFtdcRspInfoField* info, int, bool) override {
        if (info && info->ErrorID != 0) {
            std::printf("[login FAIL] %d %s\n", info->ErrorID, info->ErrorMsg);
            return;
        }
        std::puts("[login OK] subscribe...");
        static char* insts[] = {
            (char*)"au2701",(char*)"ag2701",(char*)"cu2701",(char*)"rb2701",
            (char*)"i2701",(char*)"m2701",(char*)"sc2701",
            (char*)"au2705",(char*)"ag2705",(char*)"cu2705",(char*)"rb2705",
            (char*)"i2705",(char*)"m2705",(char*)"sc2705"
        };
        api_->SubscribeMarketData(insts, 14);
    }

    void OnRspSubMarketData(CThostFtdcSpecificInstrumentField* p,
                            CThostFtdcRspInfoField* info, int, bool) override {
        if (info && info->ErrorID != 0)
            std::printf("[sub FAIL] %s  %d %s\n", p ? p->InstrumentID : "?",
                        info->ErrorID, info->ErrorMsg);
        else
            std::printf("[sub OK] %s\n", p ? p->InstrumentID : "?");
    }

    void OnRtnDepthMarketData(CThostFtdcDepthMarketDataField* d) override {
        if (!d) return;
        char buf[512];
        int n = std::snprintf(buf, sizeof buf,
            "{\"InstrumentID\":\"%s\",\"ActionDay\":\"%s\",\"TradingDay\":\"%s\",\"UpdateTime\":\"%s\",\"UpdateMillisec\":%d,"
            "\"LastPrice\":%.2f,\"BidPrice1\":%.2f}",
            d->InstrumentID, d->ActionDay, d->TradingDay, d->UpdateTime, d->UpdateMillisec,
            d->LastPrice, d->BidPrice1);
        rd_kafka_producev(g_rk, RD_KAFKA_V_TOPIC("market_ticks"),
            RD_KAFKA_V_VALUE(buf, (size_t)n),
            RD_KAFKA_V_MSGFLAGS(RD_KAFKA_MSG_F_COPY), RD_KAFKA_V_END);
        rd_kafka_poll(g_rk, 0);
        std::printf("[tick] %s\n", buf);
    }

    void OnFrontDisconnected(int r) override { std::printf("[disconnect] %d\n", r); }
    void OnRspError(CThostFtdcRspInfoField* info, int, bool) override {
        if (info) std::printf("[error] %d %s\n", info->ErrorID, info->ErrorMsg);
    }

private:
    CThostFtdcMdApi* api_;
    int reqid_ = 0;
};

int main() {
    char errstr[512];
    rd_kafka_conf_t* conf = rd_kafka_conf_new();
    rd_kafka_conf_set(conf, "bootstrap.servers", "127.0.0.1:9092", errstr, sizeof errstr);
    rd_kafka_conf_set(conf, "linger.ms", "0", errstr, sizeof errstr);
    g_rk = rd_kafka_new(RD_KAFKA_PRODUCER, conf, errstr, sizeof errstr);
    if (!g_rk) { std::printf("kafka fail: %s\n", errstr); return 1; }

    CThostFtdcMdApi* api = CThostFtdcMdApi::CreateFtdcMdApi("./flow_md/");
    MdSpi spi(api);
    api->RegisterSpi(&spi);
    api->RegisterFront((char*)"tcp://182.254.243.31:30012");
    api->Init();
    std::puts("md init, waiting...");
    api->Join();
    return 0;
}
