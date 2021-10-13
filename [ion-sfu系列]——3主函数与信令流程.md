1、主函数
这里拿jsonrpc来分析，其他rpc流程上是一样的

func main() {
	if !parse() {
		showHelp()
		os.Exit(-1)
	}

	//创建SFU和DC，这里的DC用于Simulcast和AudioLevel
	s := sfu.NewSFU(conf)
	dc := s.NewDatachannel(sfu.APIChannelLabel)
	dc.Use(datachannel.SubscriberAPI)

	//接下来是标准websocket服务器启动的流程
	upgrader := websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool {
			return true
		},
		ReadBufferSize:  1024,
		WriteBufferSize: 1024,
	}

	//这里jsonrpc基于websocket，websocket从标准http upgrade过来的
	http.Handle("/ws", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			panic(err)
		}
		defer c.Close()

		//这里创建了JSONSignal，每次真实请求到来时会新建一个Peer，进入Handle函数处理
		p := server.NewJSONSignal(sfu.NewPeer(s), logger)
		defer p.Close()

		jc := jsonrpc2.NewConn(r.Context(), websocketjsonrpc2.NewObjectStream(c), p)
		<-jc.DisconnectNotify()
	}))

	go startMetrics(metricsAddr)

	var err error
	if key != "" && cert != "" {
		logger.Info("Started listening", "addr", "https://"+addr)
		err = http.ListenAndServeTLS(addr, cert, key, nil)
	} else {
		logger.Info("Started listening", "addr", "http://"+addr)
		err = http.ListenAndServe(addr, nil)
	}
	if err != nil {
		panic(err)
	}
}

2、协商&重协商
协商(negotiate)：

WebRTC对外的类是PeerConnection，简称PC，通过信令服务交换SDP给PC进行操作；
协商就是指双方通过信令交换SDP，通过PC的一些接口，达到协商双方的媒体格式、传输地址端口等信息，从而实现推流和播放的目的。

一次协商完整流程：

本端CreateOffer-》本端SetLocalDescription(offer)-》本端发送offer-》对端SetRemoteDescription(offer)-》对端CreateAnswer-》SetLocalDescription(answer)-》对端对端返回answer-》本端SetRemoteDescription(answer)

重协商(renegotiate)：
就是指再次协商

为什么要重协商？

因为客户端和服务器的track都是变化的，重协商是通知对端的必要手段

比如：客户端发起屏幕分享，服务器有人进出房间等；

重协商的原则？

谁变化谁发起(offer)

3、信令流程
首先，客户端ws连接成功：

服务端会建立一个Peer，可以参考上边代码

然后，客户端发起第一次协商：

客户端pc.CreateOffer（一个只包含dc的offer）-》pc.SetLocalDescription(offer)，然后把offer放入Join信令，发送给服务端，然后服务器协商【pc.SetRemoteDescription(offer)-》pc.CreateAnswer-》pc.SetLocalDescription(answer)】，返回answer给客户端，至此完成数据通道(datachannel)建立。首先打通dc，是为了方便audio-level/simulcast通道的建立，此时也可以创建自定dc做定制业务。

接下来，服务端发起第二次协商：

服务端pc.CreateOffer，SetLocalDescription，发送offer，此时offer会携带上此房间内的所有track信息，客户端收到后会CreateAnswer，SetLocalDescription，把answer返回来，然后服务端pc.SetRemoteDescription(answer)，此时客户端可以收到服务器此房间内的所有流了

最后，客户端publish发流时会发起第三次协商：

同第一次流程一样，不同的是同时携带了音视频的track，本次协商完成后，服务器可以收到客户端的流了，收到之后会对同房间内的其他客户端发起重协商。
![](https://pic4.zhimg.com/80/v2-79fe3d2029c40d172d80beec1d34fd5f_1440w.jpg)

往后只要客户端或服务器track有变化，都会再次发起重协商

4 代码分析
JsonRPC所有的信令都会进入Handle函数

为了简化流程，可以暂时不看Trickle和OnIceCandidate函数，这个是开启trickle-ICE时才会有

// Handle incoming RPC call events like join, answer, offer and trickle

// JSONSignal是继承了LocalPeer，所以会继承一些属性和回调：OnOffer等。

// 可以在浏览器端ws网络工具里查看具体信令内容

func (p *JSONSignal) Handle(ctx context.Context, conn *jsonrpc2.Conn, req *jsonrpc2.Request) {
	replyError := func(err error) {
		_ = conn.ReplyWithError(ctx, req.ID, &jsonrpc2.Error{
			Code:    500,
			Message: fmt.Sprintf("%s", err),
		})
	}

	switch req.Method {
	case "join":// 首先客户端会发join信令过来
		var join Join
		err := json.Unmarshal(*req.Params, &join)
		if err != nil {
			p.Logger.Error(err, "connect: error parsing offer")
			replyError(err)
			break
		}

		//设置OnOffer，即SFU发起offer时（重协商），会使用这个回调，比如重协商时，因为有很多客户端peer同时连到SFU，每个Peer的Track增删时，SFU需要向其他Peer重协商来告诉Track的变更
		p.OnOffer = func(offer *webrtc.SessionDescription) {
			if err := conn.Notify(ctx, "offer", offer); err != nil {
				p.Logger.Error(err, "error sending offer")
			}

		}

		//设置OnIceCandidate，即SFU在ICE流程获取到新候选时，会回调这个函数，告诉客户端新增了啥候选
		p.OnIceCandidate = func(candidate *webrtc.ICECandidateInit, target int) {
			if err := conn.Notify(ctx, "trickle", Trickle{
				Candidate: *candidate,
				Target:    target,
			}); err != nil {
				p.Logger.Error(err, "error sending ice candidate")
			}
		}
		//加入某个会话(房间)
		err = p.Join(join.SID, join.UID, join.Config)
		if err != nil {
			replyError(err)
			break
		}

		//根据offer回复answer
		answer, err := p.Answer(join.Offer)
		if err != nil {
			replyError(err)
			break
		}

		_ = conn.Reply(ctx, req.ID, answer)

	//如果是客户端发offer，回复answer，此时为客户端发起重协商
	case "offer":
		var negotiation Negotiation
		err := json.Unmarshal(*req.Params, &negotiation)
		if err != nil {
			p.Logger.Error(err, "connect: error parsing offer")
			replyError(err)
			break
		}

		answer, err := p.Answer(negotiation.Desc)
		if err != nil {
			replyError(err)
			break
		}
		_ = conn.Reply(ctx, req.ID, answer)

	//如果是客户端发answer，设置SetRemoteDescription即可
	case "answer":
		var negotiation Negotiation
		err := json.Unmarshal(*req.Params, &negotiation)
		if err != nil {
			p.Logger.Error(err, "connect: error parsing offer")
			replyError(err)
			break
		}

		err = p.SetRemoteDescription(negotiation.Desc)
		if err != nil {
			replyError(err)
		}

	//如果是客户端发送Trickle-ICE的候选过来，设置即可
	case "trickle":
		var trickle Trickle
		err := json.Unmarshal(*req.Params, &trickle)
		if err != nil {
			p.Logger.Error(err, "connect: error parsing candidate")
			replyError(err)
			break
		}

		err = p.Trickle(trickle.Candidate, trickle.Target)
		if err != nil {
			replyError(err)
		}
	}
}


注意OnOffer是服务器重协商的回调，即房间内某客户端track有变化，服务器会回调此函数通知其他客户端

总结一句话，客户端《---》SFU的核心逻辑就是不断重协商，谁变化谁发起offer。