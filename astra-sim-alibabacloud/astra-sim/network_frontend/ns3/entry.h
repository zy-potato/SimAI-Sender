/* 
*Copyright (c) 2024, Alibaba Group;
*Licensed under the Apache License, Version 2.0 (the "License");
*you may not use this file except in compliance with the License.
*You may obtain a copy of the License at

*   http://www.apache.org/licenses/LICENSE-2.0

*Unless required by applicable law or agreed to in writing, software
*distributed under the License is distributed on an "AS IS" BASIS,
*WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
*See the License for the specific language governing permissions and
*limitations under the License.
*/

#ifndef __ENTRY_H__
#define __ENTRY_H__

#undef PGO_TRAINING
#define PATH_TO_PGO_CONFIG "path_to_pgo_config"
#define _QPS_PER_CONNECTION_  1
#include "common.h"
#include "ns3/applications-module.h"
#include "ns3/core-module.h"
#include "ns3/error-model.h"
#include "ns3/global-route-manager.h"
#include "ns3/internet-module.h"
#include "ns3/ipv4-static-routing-helper.h"
#include "ns3/packet.h"
#include "ns3/point-to-point-helper.h"
#include "ns3/qbb-helper.h"
#include <fstream>
#include <iostream>
#include <ns3/rdma-client-helper.h>
#include <ns3/rdma-client.h>
#include <ns3/rdma-driver.h>
#include <ns3/rdma.h>
#include <ns3/sim-setting.h>
#include <ns3/switch-node.h>
#include <time.h>
#include <unordered_map>
#include <mutex>
#include <vector>
#ifdef NS3_MTP
#include "ns3/mtp-interface.h"
#endif
#include <map>
#include <set>
#include <tuple>
#include"SimCCL/mock/MockNcclQps.h"
#include "SimCCL/mock/MockNcclLog.h"
using namespace ns3;
using namespace std;


std::map<std::pair<std::pair<int, int>,int>, AstraSim::ncclFlowTag> receiver_pending_queue;


std::map<std::pair<int, std::pair<int, int>>, AstraSim::ncclFlowTag> sender_src_port_map; 
struct task1 {
  int src;
  int dest;
  int type;
  uint64_t count;
  void *fun_arg;
  void (*msg_handler)(void *fun_arg);
  double schTime; 
};
map<std::pair<int, std::pair<int, int>>, struct task1> expeRecvHash;
map<std::pair<int, std::pair<int, int>>, uint64_t> recvHash;
map<std::pair<int, std::pair<int, int>>, struct task1> sentHash;
map<std::pair<int, int>, int64_t> nodeHash;
map<std::pair<int,std::pair<int,int>>,int> waiting_to_sent_callback;  
map<std::pair<int,std::pair<int,int>>,int>waiting_to_notify_receiver;
map<std::pair<int,std::pair<int,int>>,uint64_t>received_chunksize;  
map<std::pair<int,std::pair<int,int>>,uint64_t>sent_chunksize;

// FIX-014: flows from FLOW_FILE run beside the workload and bypass astra-sim; the run ends when
// the workload and every injected flow are done. The key set is fixed before the simulation starts.
std::map<std::tuple<uint32_t, uint32_t, uint32_t>, uint32_t> injected_keys;  // (sport, src, dst) -> flow index
std::atomic<uint32_t> injected_left{0};
// FIX-020: dependencies between injected flows. dag_pending / dag_ready of a flow are only touched on the LP of
// that flow's source (completions arrive there through ScheduleWithContext), so no lock is needed.
std::vector<std::vector<uint32_t>> dag_children;
std::vector<uint32_t> dag_pending;
std::vector<uint64_t> dag_ready_ns;
std::vector<uint16_t> injected_ports;
std::atomic<bool> workload_done{false};
std::atomic<bool> finishing{false};

bool is_injected(Ptr<RdmaQueuePair> q, uint32_t sid, uint32_t did) {
  return injected_keys.count(std::make_tuple((uint32_t)q->sport, sid, did)) > 0;
}

void finish_simulation() {
  if (finishing.exchange(true))
    return;
  for (auto it = nodeHash.begin(); it != nodeHash.end(); it++) {
    pair<int, int> p = it->first;
    if (p.second == 0) {
      std::cout << "sim_finish on sent, " << " Thread id: " << pthread_self() << std::endl;
      cout << "All data sent from node " << p.first << " is " << it->second << "\n";
    } else {
      std::cout << "sim_finish on received, " << " Thread id: " << pthread_self() << std::endl;
      cout << "All data received by node " << p.first << " is " << it->second << "\n";
    }
  }
  finish_monitor("finished");
  exit(0);
}

void dag_noop() {}
void dag_dep_done(uint32_t i, uint64_t done_ns);

bool is_barrier(const InjectedFlow &f) { return injected_dag && f.size == 0 && f.src == f.dst; }

// A barrier completes: its dependents hear about it on their own LPs, as after a flow's completion.
void dag_barrier_fire(uint32_t i) {
  for (uint32_t c : dag_children[i])
    Simulator::ScheduleWithContext(injected_flows[c].src, Time(0), &dag_dep_done, c,
                                   (uint64_t)Simulator::Now().GetNanoSeconds());
}

void dag_start(uint32_t i) {
  const InjectedFlow &f = injected_flows[i];
  Ptr<RdmaDriver> rdma = n.Get(f.src)->GetObject<RdmaDriver>();
  rdma->DisableNVLS();  // as RdmaClient::StartApplication does for a flow without NVLS
  rdma->AddQueuePair(f.src, f.dst, 0, f.size, f.pg, serverAddress[f.src], serverAddress[f.dst], injected_ports[i],
                     f.dport, has_win ? (global_t == 1 ? maxBdp : pairBdp[n.Get(f.src)][n.Get(f.dst)]) : 0,
                     global_t == 1 ? maxRtt : pairRtt[f.src][f.dst], MakeCallback(&dag_noop), MakeCallback(&dag_noop));
}

// Runs on the LP of flow i's source: one of its dependencies completed at done_ns.
void dag_dep_done(uint32_t i, uint64_t done_ns) {
  dag_ready_ns[i] = std::max(dag_ready_ns[i], done_ns);
  if (--dag_pending[i] > 0)
    return;
  const InjectedFlow &f = injected_flows[i];
  uint64_t start = std::max((uint64_t)llround(f.start_s * 1e9), dag_ready_ns[i] + f.delay_ns);
  Simulator::Schedule(NanoSeconds(start - Simulator::Now().GetNanoSeconds()), is_barrier(f) ? &dag_barrier_fire : &dag_start, i);
}

void start_injected_flows() {
  dag_children.assign(injected_flows.size(), {});
  dag_pending.assign(injected_flows.size(), 0);
  dag_ready_ns.assign(injected_flows.size(), 0);
  injected_ports.assign(injected_flows.size(), 0);
  uint32_t barriers = 0;
  for (uint32_t i = 0; i < injected_flows.size(); i++) {
    const InjectedFlow &f = injected_flows[i];
    if (is_barrier(f)) {
      if (f.src >= node_num || n.Get(f.src)->GetNodeType() != 0 || f.start_s < 0) {
        std::cerr << "invalid barrier in " << flow_file << ": line " << i << std::endl;
        exit(-1);
      }
      barriers++;
      if (f.deps.empty()) {
        Simulator::ScheduleWithContext(f.src, NanoSeconds(llround(f.start_s * 1e9)), &dag_barrier_fire, i);
        continue;
      }
      dag_pending[i] = f.deps.size();
      for (uint32_t d : f.deps)
        dag_children[d].push_back(i);
      continue;
    }
    if (f.src >= node_num || f.dst >= node_num || n.Get(f.src)->GetNodeType() != 0 ||
        n.Get(f.dst)->GetNodeType() != 0 || f.src == f.dst || f.size == 0 || f.pg > 7 || f.start_s < 0) {
      std::cerr << "invalid flow in " << flow_file << ": " << f.src << " " << f.dst << " " << f.pg << " "
                << f.dport << " " << f.size << " " << f.start_s << std::endl;
      exit(-1);
    }
    uint16_t port = portNumber[f.src][f.dst]++;
    injected_keys[std::make_tuple((uint32_t)port, f.src, f.dst)] = i;
    injected_ports[i] = port;
    if (!f.deps.empty()) {
      dag_pending[i] = f.deps.size();
      for (uint32_t d : f.deps)
        dag_children[d].push_back(i);
      continue;
    }
    RdmaClientHelper clientHelper(
        f.pg, serverAddress[f.src], serverAddress[f.dst], port, f.dport, f.size,
        has_win ? (global_t == 1 ? maxBdp : pairBdp[n.Get(f.src)][n.Get(f.dst)]) : 0,
        global_t == 1 ? maxRtt : pairRtt[f.src][f.dst], nullptr, nullptr, 0, f.src, f.dst);
    ApplicationContainer appCon = clientHelper.Install(n.Get(f.src));
    appCon.Start(Seconds(f.start_s));
  }
  if (injected_keys.size() != injected_flows.size() - barriers) {
    std::cerr << "FLOW_FILE has more than 65536 flows between one pair" << std::endl;
    exit(-1);
  }
  injected_left = injected_flows.size() - barriers;
  if (!injected_flows.empty())
    std::cout << "injected flows: " << injected_flows.size() - barriers << ", barriers: " << barriers << std::endl;
}

bool is_sending_finished(int src,int dst,AstraSim::ncclFlowTag flowTag){
  int tag_id = flowTag.current_flow_id;
  if (waiting_to_sent_callback.count(
          std::make_pair(tag_id, std::make_pair(src, dst)))) {
    if (--waiting_to_sent_callback[std::make_pair(
            tag_id, std::make_pair(src, dst))] == 0) {
      waiting_to_sent_callback.erase(
          std::make_pair(tag_id, std::make_pair(src, dst)));
      return true;
    }
  }
  return false;
}

bool is_receive_finished(int src,int dst,AstraSim::ncclFlowTag flowTag){
  int tag_id = flowTag.current_flow_id;
  map<std::pair<int,std::pair<int,int>>,int>::iterator it;
  MockNcclLog* NcclLog = MockNcclLog::getInstance();
  if (waiting_to_notify_receiver.count(
          std::make_pair(tag_id, std::make_pair(src, dst)))) {
    NcclLog->writeLog(NcclLogLevel::DEBUG," is_receive_finished waiting_to_notify_receiver  tag_id  %d src  %d dst  %d count  %d",tag_id,src,dst,waiting_to_notify_receiver[std::make_pair(
                     tag_id, std::make_pair(src, dst))]);
    if (--waiting_to_notify_receiver[std::make_pair(
            tag_id, std::make_pair(src, dst))] == 0) {
      waiting_to_notify_receiver.erase(
          std::make_pair(tag_id, std::make_pair(src, dst)));
      return true;
    }
  }
  return false;
}

void SendFlow(int src, int dst, uint64_t maxPacketCount,
              void (*msg_handler)(void *fun_arg), void *fun_arg, int tag, AstraSim::sim_request *request) {
  MockNcclLog*NcclLog = MockNcclLog::getInstance();
  uint64_t PacketCount=((maxPacketCount+_QPS_PER_CONNECTION_-1)/_QPS_PER_CONNECTION_);
  uint64_t leftPacketCount = maxPacketCount;
  for(int index = 0 ;index<_QPS_PER_CONNECTION_;index++){
  uint64_t real_PacketCount = min(PacketCount,leftPacketCount);
  leftPacketCount-=real_PacketCount;
  uint32_t port = portNumber[src][dst]++; 
  // FIX-020: after the 16-bit counter wraps, skip the ports of injected flows between the same pair; reusing one
  // made the collective flow look injected and the workload never heard that it finished.
  for (uint32_t tries = 0; !injected_keys.empty() &&
       injected_keys.count(std::make_tuple((uint32_t)(uint16_t)port, (uint32_t)src, (uint32_t)dst)); tries++) {
    if (tries == 65536) {
      std::cerr << "no free sport between " << src << " and " << dst << ": FLOW_FILE uses all 65536" << std::endl;
      exit(-1);
    }
    port = portNumber[src][dst]++;
  }
    {
      #ifdef NS3_MTP
      MtpInterface::explicitCriticalSection cs;
      #endif
      sender_src_port_map[make_pair(port, make_pair(src, dst))] = request->flowTag;
      #ifdef NS3_MTP
      cs.ExitSection();
      #endif
    }
  int flow_id = request->flowTag.current_flow_id;
  bool nvls_on = request->flowTag.nvls_on;
  int pg = 3, dport = 100;

  // send_lat bucketing: select latency based on (algorithm, protocol) from NCCL v2.30 tuning.
  // Formula: send_lat_ns = (baseLatencies[algo][proto] + hwLatencies[hw][algo][proto]) * 1000
  // Source: nccl-2.30/src/graph/tuning.cc L150-174
  // Table value 0 = unsupported (algo, proto) combo → use default fallback.
  // NVLINK table: for same-node (intra-node) communication
  static const int send_lat_table_nvlink[7][3] = {
    /* Tree:       baseLat(6.8,14,8.4)+hwLat(0.6,1.25,4) */  {7400, 15250, 12400},
    /* Ring:       baseLat(6.6,14,8.4)+hwLat(0.6,1.9,3.4) */  {7200, 15900, 11800},
    /* CollNetDir: baseLat(0)+hwLat(0,0,3.7)              */  {0, 0, 3700},
    /* CollNetChn: baseLat(0)+hwLat(0,0,2.8)              */  {0, 0, 2800},
    /* NVLS:       baseLat(0)+hwLat(0,0,25)               */  {0, 0, 25000},
    /* NVLS_TREE:  baseLat(0)+hwLat(0,0,25)               */  {0, 0, 25000},
    /* PAT:        baseLat(8)+hwLat(0,0,4), Simple-only   */  {0, 0, 12000},
  };
  // NET table: for cross-node (inter-node) communication
  static const int send_lat_table_net[7][3] = {
    /* Tree:       baseLat(6.8,14,8.4)+hwLat_NET(5,8.5,14)   */  {11800, 22500, 22400},
    /* Ring:       baseLat(6.6,14,8.4)+hwLat_NET(2.7,4,14)    */  {9300, 18000, 22400},
    /* CollNetDir: baseLat(0)+hwLat_NET(0,0,31)               */  {0, 0, 31000},
    /* CollNetChn: baseLat(0)+hwLat_NET(0,0,30)               */  {0, 0, 30000},
    /* NVLS:       baseLat(0)+hwLat_NET(0,0,18)               */  {0, 0, 18000},
    /* NVLS_TREE:  baseLat(0)+hwLat_NET(0,0,20.9)             */  {0, 0, 20900},
    /* PAT:        baseLat(8)+hwLat_NET(0,0,14), Simple-only  */  {0, 0, 22000},
  };

  int send_lat = 6000; // default fallback (6 μs)
  int algo = request->flowTag.algorithm;
  int proto = request->flowTag.protocol;
  if (algo >= 0 && algo < 7 && proto >= 0 && proto < 3) {
    // Dynamic link type detection: use gpus_per_node from flowTag (set by NcclFlowModel)
    int gpus_per_node = request->flowTag.gpus_per_node;
    if (gpus_per_node <= 0) gpus_per_node = 8; // fallback for v2.20 / backward compat
    bool same_node = (src / gpus_per_node) == (dst / gpus_per_node);
    const int (*table)[3] = same_node ? send_lat_table_nvlink : send_lat_table_net;
    int table_val = table[algo][proto];
    if (table_val > 0) { // 0 = unsupported combo, keep default
      send_lat = table_val;
    }
  }
  // AS_SEND_LAT env var overrides everything (highest priority, for A/B experiments).
  // Unit: ns, same as the tables above. Parsed once; -1 means "not set, use table".
  static const int send_lat_override = [NcclLog] {
    const char* send_lat_env = std::getenv("AS_SEND_LAT");
    if (!send_lat_env) {
      std::cout << "send_lat: per-(algorithm, protocol, link) table, unit ns" << std::endl;
      return -1;
    }
    int v = -1;
    try {
      v = std::stoi(send_lat_env);
    } catch (const std::exception& e) {
      v = -1;
    }
    if (v < 0) {
      NcclLog->writeLog(NcclLogLevel::ERROR,"send_lat set error");
      std::cerr << "AS_SEND_LAT must be a non-negative integer in ns, got: " << send_lat_env << std::endl;
      exit(-1);
    }
    std::cout << "send_lat: AS_SEND_LAT override = " << v << " ns" << std::endl;
    return v;
  }();
  if (send_lat_override >= 0) {
    send_lat = send_lat_override;
  }
  flow_input.idx++;
  if(real_PacketCount == 0) real_PacketCount = 1;
    MockNcclLog* NcclLog = MockNcclLog::getInstance();
    NcclLog->writeLog(NcclLogLevel::DEBUG," [Packet sending event]  %dSendFlow to  %d channelid:  %d flow_id  %d srcip  %d dstip  %d size:  %llu at the tick:  %d",src,dst,tag,flow_id,serverAddress[src],serverAddress[dst],maxPacketCount,AstraSim::Sys::boostedTick());
    NcclLog->writeLog(NcclLogLevel::DEBUG," request->flowTag [Packet sending event]  %dSendFlow to  %d tag_id:  %d flow_id  %d srcip  %d dstip  %d size:  %llu at the tick:  %d",request->flowTag.sender_node,request->flowTag.receiver_node,request->flowTag.tag_id,request->flowTag.current_flow_id,serverAddress[src],serverAddress[dst],maxPacketCount,AstraSim::Sys::boostedTick());
  RdmaClientHelper clientHelper(
      pg, serverAddress[src], serverAddress[dst], port, dport, real_PacketCount,
      has_win ? (global_t == 1 ? maxBdp : pairBdp[n.Get(src)][n.Get(dst)]) : 0,
      global_t == 1 ? maxRtt : pairRtt[src][dst], msg_handler, fun_arg, tag,
      src, dst);
  if(nvls_on) clientHelper.SetAttribute("NVLS_enable", UintegerValue (1));
  {
    #ifdef NS3_MTP
    MtpInterface::explicitCriticalSection cs;
    #endif
    ApplicationContainer appCon = clientHelper.Install(n.Get(src));
    appCon.Start(NanoSeconds(send_lat));
    waiting_to_sent_callback[std::make_pair(request->flowTag.current_flow_id,std::make_pair(src,dst))]++;
    waiting_to_notify_receiver[std::make_pair(request->flowTag.current_flow_id,std::make_pair(src,dst))]++;
    #ifdef NS3_MTP
    cs.ExitSection();
    #endif
  }
  NcclLog->writeLog(NcclLogLevel::DEBUG,"waiting_to_notify_receiver  current_flow_id  %d src  %d dst  %d count  %d",request->flowTag.current_flow_id,src,dst,waiting_to_notify_receiver[std::make_pair(request->flowTag.tag_id,std::make_pair(src,dst))]);
  }
}

void notify_receiver_receive_data(int sender_node, int receiver_node,
                                  uint64_t message_size, AstraSim::ncclFlowTag flowTag) {
  {
    #ifdef NS3_MTP
    MtpInterface::explicitCriticalSection cs;   
    #endif                         
    MockNcclLog* NcclLog = MockNcclLog::getInstance();
    NcclLog->writeLog(NcclLogLevel::DEBUG," %d notify recevier:  %d message size:  %llu",sender_node,receiver_node,message_size);
    int tag = flowTag.tag_id;   
    if (expeRecvHash.find(make_pair(
            tag, make_pair(sender_node, receiver_node))) != expeRecvHash.end()) {
      task1 t2 =
          expeRecvHash[make_pair(tag, make_pair(sender_node, receiver_node))];
    MockNcclLog* NcclLog = MockNcclLog::getInstance();
    NcclLog->writeLog(NcclLogLevel::DEBUG," %d notify recevier:  %d message size:  %llu t2.count:  %llu channle id:  %d",sender_node,receiver_node,message_size,t2.count,flowTag.channel_id);
      AstraSim::RecvPacketEventHadndlerData* ehd = (AstraSim::RecvPacketEventHadndlerData*) t2.fun_arg;
      if (message_size == t2.count) {
        NcclLog->writeLog(NcclLogLevel::DEBUG," message_size = t2.count expeRecvHash.erase  %d notify recevier:  %d message size:  %llu channel_id  %d",sender_node,receiver_node,message_size,tag);
        expeRecvHash.erase(make_pair(tag, make_pair(sender_node, receiver_node)));
        #ifdef NS3_MTP
        cs.ExitSection();
        #endif
        assert(ehd->flowTag.current_flow_id == -1 && ehd->flowTag.child_flow_id == -1);
        ehd->flowTag = flowTag;
        t2.msg_handler(t2.fun_arg);
        goto receiver_end_1st_section;
      } else if (message_size > t2.count) {
        recvHash[make_pair(tag, make_pair(sender_node, receiver_node))] =
            message_size - t2.count;
        NcclLog->writeLog(NcclLogLevel::DEBUG,"message_size > t2.count expeRecvHash.erase %d notify recevier:  %d message size:  %llu channel_id  %d",sender_node,receiver_node,message_size,tag);
        expeRecvHash.erase(make_pair(tag, make_pair(sender_node, receiver_node)));
        #ifdef NS3_MTP
        cs.ExitSection();
        #endif
        assert(ehd->flowTag.current_flow_id == -1 && ehd->flowTag.child_flow_id == -1);
        ehd->flowTag = flowTag;
        t2.msg_handler(t2.fun_arg);
        goto receiver_end_1st_section;
      } else {
        t2.count -= message_size;
        expeRecvHash[make_pair(tag, make_pair(sender_node, receiver_node))] = t2;
      }
    } else {
      receiver_pending_queue[std::make_pair(std::make_pair(receiver_node, sender_node),tag)] = flowTag;
      if (recvHash.find(make_pair(tag, make_pair(sender_node, receiver_node))) ==
          recvHash.end()) {
        recvHash[make_pair(tag, make_pair(sender_node, receiver_node))] =
            message_size;
      } else {
        recvHash[make_pair(tag, make_pair(sender_node, receiver_node))] +=
            message_size;
      }
    }
    #ifdef NS3_MTP
    cs.ExitSection();
    #endif
  receiver_end_1st_section:
    {
    #ifdef NS3_MTP
    MtpInterface::explicitCriticalSection cs2;
    #endif  
    if (nodeHash.find(make_pair(receiver_node, 1)) == nodeHash.end()) {
      nodeHash[make_pair(receiver_node, 1)] = message_size;
    } else {
      nodeHash[make_pair(receiver_node, 1)] += message_size;
    }
    #ifdef NS3_MTP
    cs2.ExitSection();
    #endif
    }
  }
}

void notify_sender_sending_finished(int sender_node, int receiver_node,
                                    uint64_t message_size, AstraSim::ncclFlowTag flowTag) {
  { 
    MockNcclLog * NcclLog = MockNcclLog::getInstance();
    #ifdef NS3_MTP
    MtpInterface::explicitCriticalSection cs;
    #endif    
    int tag = flowTag.tag_id;        
    if (sentHash.find(make_pair(tag, make_pair(sender_node, receiver_node))) !=
      sentHash.end()) {
      task1 t2 = sentHash[make_pair(tag, make_pair(sender_node, receiver_node))];
      AstraSim::SendPacketEventHandlerData* ehd = (AstraSim::SendPacketEventHandlerData*) t2.fun_arg;
      ehd->flowTag=flowTag;   
      if (t2.count == message_size) {
        sentHash.erase(make_pair(tag, make_pair(sender_node, receiver_node)));
        if (nodeHash.find(make_pair(sender_node, 0)) == nodeHash.end()) {
          nodeHash[make_pair(sender_node, 0)] = message_size;
        } else {
          nodeHash[make_pair(sender_node, 0)] += message_size;
        }
        #ifdef NS3_MTP
        cs.ExitSection();
        #endif
        t2.msg_handler(t2.fun_arg);
        goto sender_end_1st_section;
      }else{
        NcclLog->writeLog(NcclLogLevel::ERROR,"sentHash msg size != sender_node %d receiver_node %d message_size %lu flow_id ",sender_node,receiver_node,message_size);
      }
    }else{
      NcclLog->writeLog(NcclLogLevel::ERROR,"sentHash cann't find sender_node %d receiver_node %d message_size %lu",sender_node,receiver_node,message_size);
    }       
    #ifdef NS3_MTP
    cs.ExitSection();
    #endif
  }
sender_end_1st_section:
  return;
}


void notify_sender_packet_arrivered_receiver(int sender_node, int receiver_node,
                                    uint64_t message_size, AstraSim::ncclFlowTag flowTag) {
  int tag = flowTag.channel_id;
  if (sentHash.find(make_pair(tag, make_pair(sender_node, receiver_node))) !=
      sentHash.end()) {
    task1 t2 = sentHash[make_pair(tag, make_pair(sender_node, receiver_node))];
    AstraSim::SendPacketEventHandlerData* ehd = (AstraSim::SendPacketEventHandlerData*) t2.fun_arg;
    ehd->flowTag=flowTag;
    if (t2.count == message_size) {
      sentHash.erase(make_pair(tag, make_pair(sender_node, receiver_node)));
      if (nodeHash.find(make_pair(sender_node, 0)) == nodeHash.end()) {
        nodeHash[make_pair(sender_node, 0)] = message_size;
      } else {
        nodeHash[make_pair(sender_node, 0)] += message_size;
      }
      t2.msg_handler(t2.fun_arg);
    }
  }
}

// FIX-009: QpComplete fires on the sender's LP when the last ACK arrives. The receiver's NIC and
// astra-sim state belong to the receiver's LP, so that part runs there, at the same time stamp.
// notify_size 0 means the chunk still has QPs in flight.
void receiver_qp_finish(uint32_t sid, uint32_t did, uint16_t pg, uint16_t sport,
                        uint64_t notify_size, AstraSim::ncclFlowTag flowTag) {
  Ptr<RdmaDriver> rdma = n.Get(did)->GetObject<RdmaDriver>();
  rdma->m_rdma->DeleteRxQp(serverAddress[sid].Get(), pg, sport);
  if (notify_size > 0) {
    notify_receiver_receive_data(sid, did, notify_size, flowTag);
  }
}

void qp_finish(FILE *fout, Ptr<RdmaQueuePair> q) {
  uint32_t sid = ip_to_node_id(q->sip), did = ip_to_node_id(q->dip);
  uint64_t base_rtt = pairRtt[sid][did], b = pairBw[sid][did];
  uint32_t total_bytes =
      q->m_size +
      ((q->m_size - 1) / packet_payload_size + 1) *
          (CustomHeader::GetStaticWholeHeaderSize() -
           IntHeader::GetStaticSize()); 
  uint64_t standalone_fct = base_rtt + total_bytes * 8000000000lu / b;
  fprintf(fout, "%08x %08x %u %u %lu %lu %lu %lu\n", q->sip.Get(), q->dip.Get(),
          q->sport, q->dport, q->m_size, q->startTime.GetTimeStep(),
          (Simulator::Now() - q->startTime).GetTimeStep(), standalone_fct);
  fflush(fout);

  if (is_injected(q, sid, did)) {
    Simulator::ScheduleWithContext(did, Time(0), &receiver_qp_finish, sid, did, q->m_pg, q->sport,
                                   (uint64_t)0, AstraSim::ncclFlowTag());
    uint32_t i = injected_keys.at(std::make_tuple((uint32_t)q->sport, sid, did));
    for (uint32_t c : dag_children[i])
      Simulator::ScheduleWithContext(injected_flows[c].src, Time(0), &dag_dep_done, c,
                                     (uint64_t)Simulator::Now().GetNanoSeconds());
    if (--injected_left == 0 && workload_done)
      finish_simulation();
    return;
  }

  AstraSim::ncclFlowTag flowTag;
  uint64_t notify_size = 0;
  {
    #ifdef NS3_MTP
    MtpInterface::explicitCriticalSection cs;
    #endif
    MockNcclLog* NcclLog = MockNcclLog::getInstance();
    NcclLog->writeLog(NcclLogLevel::DEBUG,"qp finish, src:  %d did:  %d port:  %d total bytes:  %llu at the tick:  %d",sid,did,q->sport,q->m_size,AstraSim::Sys::boostedTick());
    if (sender_src_port_map.find(make_pair(q->sport, make_pair(sid, did))) ==
        sender_src_port_map.end()) {
      NcclLog->writeLog(NcclLogLevel::ERROR,"could not find the tag, there must be something wrong");
      exit(-1);
    }
    flowTag = sender_src_port_map[make_pair(q->sport, make_pair(sid, did))];
    sender_src_port_map.erase(make_pair(q->sport, make_pair(sid, did)));
    received_chunksize[std::make_pair(flowTag.current_flow_id,std::make_pair(sid,did))]+=q->m_size;
    if(is_receive_finished(sid,did,flowTag)) {
      notify_size = received_chunksize[std::make_pair(flowTag.current_flow_id,std::make_pair(sid,did))];
      received_chunksize.erase(std::make_pair(flowTag.current_flow_id,std::make_pair(sid,did)));
    }
    #ifdef NS3_MTP
    cs.ExitSection();
    #endif
  }
  Simulator::ScheduleWithContext(did, Time(0), &receiver_qp_finish, sid, did, q->m_pg, q->sport,
                                 notify_size, flowTag);
}

void send_finish(FILE *fout, Ptr<RdmaQueuePair> q) {
  uint32_t sid = ip_to_node_id(q->sip), did = ip_to_node_id(q->dip);
  if (is_injected(q, sid, did))
    return;
  AstraSim::ncclFlowTag flowTag;
  MockNcclLog* NcclLog = MockNcclLog::getInstance();
  NcclLog->writeLog(NcclLogLevel::DEBUG,"[Packet sent from NIC] send finish, src:  %d did:  %d port:  %d srcip  %d dstip  %d total bytes:  %llu at the tick:  %d",sid,did,q->sport,q->sip,q->dip,q->m_size,AstraSim::Sys::boostedTick());
  uint64_t all_sent_chunksize;
  {
    #ifdef NS3_MTP
    MtpInterface::explicitCriticalSection cs;
    #endif
    flowTag = sender_src_port_map[make_pair(q->sport, make_pair(sid, did))];
    sent_chunksize[std::make_pair(flowTag.current_flow_id,std::make_pair(sid,did))]+=q->m_size;
    if(!is_sending_finished(sid,did,flowTag)) {
      #ifdef NS3_MTP
      cs.ExitSection();
      #endif
      return;
    }
    all_sent_chunksize = sent_chunksize[std::make_pair(flowTag.current_flow_id,std::make_pair(sid,did))];
    sent_chunksize.erase(std::make_pair(flowTag.current_flow_id,std::make_pair(sid,did)));
    #ifdef NS3_MTP
    cs.ExitSection();
    #endif
  }
  notify_sender_sending_finished(sid, did, all_sent_chunksize, flowTag);
}

int main1(string network_topo,string network_conf) {
  clock_t begint, endt;
  begint = clock();

  if (!ReadConf(network_topo,network_conf))
    return -1;
  SetConfig();
  SetupNetwork(qp_finish,send_finish);
  start_injected_flows();
  if (enable_monitor)
    schedule_monitor();

std::cout << "Running Simulation.\n";
  fflush(stdout);
  NS_LOG_INFO("Run Simulation.");

  endt = clock();
  return 0;
}
#endif