[ion-sfu系列]——1为什么用ion-sfu

1、简介
ion-sfu作为ion分布式架构里的核心模块，SFU是选择转发单元的简称，可以分发WebRTC的媒体流。ion-sfu从pion/ion拆分出来，经过社区打磨，是目前GO方案中最成熟且使用最广的SFU。



https://github.com/pion/ion-sfu

已经有多家开始商用了，这点国外比较快，比如：

100ms - Video conferencing infrastructure for a video-first world

Free Screen Sharing | Screenleap

A virtual office for remote teams

2、ion-sfu优点
纯GO，开发效率高，且能帮你绕过很多坑
单进程多协程模型
可以利用多核，
大大降低级联/单端口复杂度【其他SFU，可能存在本机不同worker间relay的问题；监听单端口时，存在worker间抢包的问题】
高并发，曾在谷歌云4核压测到单房间50方会议 (大概2500路流-0.5Mbps)
功能全面：
双PeerConnection+多Track设计，有良好的浏览器兼容性，节省系统资源
支持多对多音视频通信；
支持大小流Simulcast；
支持屏幕分享Screenshare；
支持发言方自动检测Audio-Level-Detect；
支持定制DataChannel；
支持节点间Relay；
支持单端口，大大降低部署难度
完善的抗弱网机制，抗丢包40%左右，支持TWCC/REMB+PLI/FIR+Nack+SR/RR等
配套SDK完善，JS/Flutter/GO等
3、使用方式
ion-sfu使用方式有两种：

作为服务使用，比如编译带grpc、jsonrpc、allrpc信令的ion-sfu
作为包使用，import导入，然后做二次开发；此时抛弃了cmd下边的信令层，只需导入pkg/sfu下边的包即可，然后自行定制信令层，可以在sfu、session、peer层面，通过继承接口定制自己的业务；