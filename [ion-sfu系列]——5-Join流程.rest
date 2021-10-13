1 简介
这里以JsonRPC为例，前边提到过，所有信令入口是Handle函数。

推荐使用vscode等IDE分析，使用command+左键点击，跳转很方便，command+shift+F可以搜索关键字。

本文分析会省略Trickle-ICE和datachannel处理部分代码，只分析核心流程，这样更容易理解。

首先，来看一下ion-sdk-js的join流程：

const offer = await this.transports[Role.pub].pc.createOffer();//sdk端的pub是用来推流
    await this.transports[Role.pub].pc.setLocalDescription(offer);
    const answer = await this.signal.join(sid, uid, offer);//这里发送信令join到SFU

    await this.transports[Role.pub].pc.setRemoteDescription(answer);
    this.transports[Role.pub].candidates.forEach((c) => this.transports![Role.pub].pc.addIceCandidate(c));
    this.transports[Role.pub].pc.onnegotiationneeded = this.onNegotiationNeeded.bind(this);
然后，一张简图表示PeerLocal和Publisher、Subscriber关系

![](https://pic4.zhimg.com/80/v2-243a150d8306b70ccb6f20e6b2142217_1440w.jpg)

这里Publisher其实是代表对面是pub，用来收pub的流


2 Join信令逻辑
PeerLocal是信令连接成功后，NewPeer创建的，可以理解为SFU端的Peer

func (p *JSONSignal) Handle(ctx context.Context, conn *jsonrpc2.Conn, req *jsonrpc2.Request) {
。。。
    switch req.Method {
    case "join":
        var join Join
        err := json.Unmarshal(*req.Params, &join)
        if err != nil {
            p.Logger.Error(err, "connect: error parsing offer")
            replyError(err)
            break
        }
        //设置OnOffer回调，SFU需要重协商时，会调用这个函数
        p.OnOffer = func(offer *webrtc.SessionDescription) {
            if err := conn.Notify(ctx, "offer", offer); err != nil {
                p.Logger.Error(err, "error sending offer")
            }

        }
    //设置OnIceCandidate，SFU收到新候选时，会回调这个函数
        p.OnIceCandidate = func(candidate *webrtc.ICECandidateInit, target int) {
            if err := conn.Notify(ctx, "trickle", Trickle{
                Candidate: *candidate,
                Target:    target,
            }); err != nil {
                p.Logger.Error(err, "error sending ice candidate")
            }
        }
        //调用PeerLocal.Join
        err = p.Join(join.SID, join.UID, join.Config)
        if err != nil {
            replyError(err)
            break
        }
        //调用PeerLocal.Answer生成answer
        answer, err := p.Answer(join.Offer)
        if err != nil {
            replyError(err)
            break
        }
        //返回answer
        _ = conn.Reply(ctx, req.ID, answer)
接下来分析一下，Peer.Join和Peer.Answer

2 PeerLocal.Join分析
最终进入的是PeerLocal.Join

func (p *PeerLocal) Join(sid, uid string, config ...JoinConfig) error {
...
    s, cfg := p.provider.GetSession(sid)//这里实际调的是SFU.GetSession，获取或创建一个session
    p.session = s

    if !conf.NoSubscribe {
        p.subscriber, err = NewSubscriber(uid, cfg)//创建subscriber，来管理一组downtrack
        if err != nil {
            return fmt.Errorf("error creating transport: %v", err)
        }

        p.subscriber.noAutoSubscribe = conf.NoAutoSubscribe

        //设置subscriber的重协商回调函数，最终调用subscriber.Negotiate()就会触发此函数
        //调用宗旨：subcriber的一组downtrack有变化，比如增加、删除，此时需要subscriber重协商，
        //重协商的流程在前边的文章有讲过
        p.subscriber.OnNegotiationNeeded(func() {
            p.Lock()
            defer p.Unlock()

            if p.remoteAnswerPending {
                p.negotiationPending = true//是否为协商中
                return
            }

            Logger.V(1).Info("Negotiation needed", "peer_id", p.id)
            offer, err := p.subscriber.CreateOffer()//协商第一步骤CreateOffer+SetLocalDescription
            if err != nil {
                Logger.Error(err, "CreateOffer error")
                return
            }

            p.remoteAnswerPending = true
            if p.OnOffer != nil && !p.closed.get() {
                Logger.V(0).Info("Send offer", "peer_id", p.id)
                p.OnOffer(&offer)//回调信令发送offer
            }
        })

。。。
    }

    if !conf.NoPublish {
        //创建Publisher，创建上行pc以及设置pc.OnTrack，这是客户端上行流的核心驱动函数
        //熟悉webrtc的都知道OnTrack是收到了远端track流才会触发，比如音频、视频
        p.publisher, err = NewPublisher(uid, p.session, &cfg)
        if err != nil {
            return fmt.Errorf("error creating transport: %v", err)
        }
。。。

    p.session.AddPeer(p)//加入session管理

    Logger.V(0).Info("PeerLocal join SessionLocal", "peer_id", p.id, "session_id", sid)

    if !conf.NoSubscribe {
        p.session.Subscribe(p)//使p订阅session中的其他peer
    }
    return nil
}
接下来分析一下session.Subscribe的核心代码

// 使peer订阅房间内所有其他peer的流
func (s *SessionLocal) Subscribe(peer Peer) {
。。。
    // 循环遍历房间内的peers，对每个peer的Publisher下的router进行操作：根据router的所有receiver，创建downtrack，并增加到peer.Subscriber中
    for _, p := range peers {
        err := p.Publisher().GetRouter().AddDownTracks(peer.Subscriber(), nil)
        if err != nil {
            Logger.Error(err, "Subscribing to Router err")
            continue
        }
    }
。。。
    peer.Subscriber().negotiate()//订阅好了，重协商
}
这里提一下关键函数调用链：

router.AddDownTracks—》router.AddDownTrack—》Subscriber.AddDownTrack/Receiver.AddDownTrack

func (r *router) AddDownTrack(sub *Subscriber, recv Receiver) (*DownTrack, error) {
    for _, dt := range sub.GetDownTracks(recv.StreamID()) {//避免重复添加
        if dt.ID() == recv.TrackID() {
            return dt, nil
        }
    }

    codec := recv.Codec()
    if err := sub.me.RegisterCodec(codec, recv.Kind()); err != nil {
        return nil, err
    }
    //创建downtrack，downtrack用来给客户端下发流
    downTrack, err := NewDownTrack(webrtc.RTPCodecCapability{
        MimeType:     codec.MimeType,
        ClockRate:    codec.ClockRate,
        Channels:     codec.Channels,
        SDPFmtpLine:  codec.SDPFmtpLine,
        RTCPFeedback: []webrtc.RTCPFeedback{{"goog-remb", ""}, {"nack", ""}, {"nack", "pli"}},
    }, recv, r.bufferFactory, sub.id, r.config.MaxPacketTrack)
    if err != nil {
        return nil, err
    }
    //把downtrack增加到pc中
    if downTrack.transceiver, err = sub.pc.AddTransceiverFromTrack(downTrack, webrtc.RTPTransceiverInit{
        Direction: webrtc.RTPTransceiverDirectionSendonly,
    }); err != nil {
        return nil, err
    }

    // 设置关闭回调，关闭时pc自动删除track
    downTrack.OnCloseHandler(func() {
        if sub.pc.ConnectionState() != webrtc.PeerConnectionStateClosed {
            if err := sub.pc.RemoveTrack(downTrack.transceiver.Sender()); err != nil {
                if err == webrtc.ErrConnectionClosed {
                    return
                }
                Logger.Error(err, "Error closing down track")
            } else {//如果删除成功，再从sub中删除，然后重协商
                sub.RemoveDownTrack(recv.StreamID(), downTrack)
                sub.negotiate()
            }
        }
    })

  //设置OnBind回调，DownTrack.Bind()里会调用这个；PC协商完成时，DownTrack.Bind()会触发
    downTrack.OnBind(func() {
        go sub.sendStreamDownTracksReports(recv.StreamID())
    })

  //增加downTrack到sub中，sub只是用来管理downtracks和生成SenderReport等
    sub.AddDownTrack(recv.StreamID(), downTrack)

  //增加downTrack到WebRTCReceiver中，实际收发包是WebRTCReceiver来控制，在writeRTP中
    recv.AddDownTrack(downTrack, r.config.Simulcast.BestQualityFirst)
    return downTrack, nil
}
3 PeerLocal.Answer分析
func (p *PeerLocal) Answer(sdp webrtc.SessionDescription) (*webrtc.SessionDescription, error) {
。。。

    answer, err := p.publisher.Answer(sdp)
    if err != nil {
        return nil, fmt.Errorf("error creating answer: %v", err)
    }

    Logger.V(0).Info("PeerLocal send answer", "peer_id", p.id)

    return &answer, nil
}

4 总结
总结一下：

连接成功，创建PeerLocal，Join信令进入Handle函数
PeerLocal.Join
获取或创建一个session
给PeerLocal创建Subscriber和Publisher，并设置他们的一些回调函数
使PeerLocal订阅session中的其他peer，因为此时其他peer可能正在推流
router.AddDownTracks—》router.AddDownTrack—》Subscriber.AddDownTrack/Receiver.AddDownTrack
PeerLocal.Subscriber().negotiate()；订阅好了，协商，这里是第二次重协商，完成后客户端可以收到其他人的流了

PeerLocal.Answer生成answer
信令发送answer
客户端收到answer后，完成第一次协商，此时pub的dc通道打通了（在前边的文章有一张图，作为参考）
![](https://pic3.zhimg.com/80/v2-08b745f1b59208df75eb8560594995d2_1440w.jpg)
