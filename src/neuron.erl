-module(neuron).
-behaviour(gen_node).

-export([init/1, handle_call/3, handle_cast/2,
         handle_broadcast/3, handle_gossip/3, handle_ask/3,
         handle_info/2, terminate/2]).
-export([set_s/2, set_w/3, get_state/1, get_s/1, set_beta/2, set_beta_gossip/2,
            clamp/2, unclamp/1, set_update_weights_gossip/2, set_update_weights/2, set_p/3,
            set_b/2, get_b/1, set_b_gossip/2]).
-export([debug/1]).

-record(state, {
    s = 0 :: 0 | 1,                        %% S: current state (0 or 1)
    clamp = undefined :: undefined | 0 | 1,%% external clamp force
    sj = #{} :: #{pid() => 0 | 1},         %% Sj: neighbor states
    w = #{} :: #{pid() => float()},        %% Wj: weights
    c = #{} :: #{pid() => non_neg_integer()}, %% Cj: co-occurrence counter (S=1 & Sj=1)
    p = #{} :: #{pid() => float()},        %% Pj: co-occurrence probability
    pm = #{} :: #{pid() => float()},       %% pj: neighbor marginal probability (updated ONLY from sync broadcast, never computed locally)
    max_samples :: pos_integer(),          %% batch size before weight update
    sample_count = 0 :: non_neg_integer(), %% samples collected in current batch
    r :: float(),                           %% learning rate
    init_w = undefined :: float() | undefined, %% default weight for new neighbors
    beta = 1.0 :: float(),                 %% β = 1/T: inverse temperature (higher = more deterministic)
    b = 0.0 :: float(),                    %% b: bias, added to energy E = ΣSj·Wj + b
    bp = 0.0 :: float(),                   %% bp: running average of S (for bias learning)
    sc = 0 :: non_neg_integer(),           %% sc: S=1 counter in current batch (for bias learning)
    update_weights = true :: boolean(),    %% enable/disable weight + bias learning
    interval :: pos_integer()              %% tick interval (ms)
}).

set_s(Pid, V) when V =:= 0; V =:= 1 ->
    gen_node:cast(Pid, {set_s, V}).
set_w(Pid, Peer, W) ->
    gen_node:cast(Pid, {set_w, Peer, W}).
get_state(Pid) ->
    gen_node:call(Pid, get_state).
get_s(Pid) ->
    gen_node:call(Pid, get_s).

debug(Pid)->
	gen_node:call(Pid,debug).

set_beta(Pid, Beta) ->
    gen_node:cast(Pid, {set_beta, Beta}).
set_beta_gossip(Pid, Beta) ->
    gen_node:gossip(Pid, {set_beta, Beta}).

clamp(Pid, V) when V =:= 0; V =:= 1 ->
    gen_node:cast(Pid, {clamp, V}).
unclamp(Pid) ->
    gen_node:cast(Pid, unclamp).

set_update_weights_gossip(Pid, Bool) ->
    gen_node:gossip(Pid, {set_update_weights, Bool}).

set_update_weights(Pid, Bool) ->
    gen_node:cast(Pid, {set_update_weights, Bool}).

set_p(Pid, Peer, Pj) ->
    gen_node:cast(Pid, {set_p, Peer, Pj}).

set_b(Pid, B) ->
    gen_node:cast(Pid, {set_b, B}).
get_b(Pid) ->
    gen_node:call(Pid, get_b).
set_b_gossip(Pid, B) ->
    gen_node:gossip(Pid, {set_b, B}).

init(Args) ->
    MaxSamples = proplists:get_value(max_samples, Args, 100),
    R = proplists:get_value(r, Args, 0.01),
    Interval = proplists:get_value(interval, Args, 1000),
    Beta = proplists:get_value(beta, Args, 1.0),
    B = proplists:get_value(b, Args, 0.0),
    UpdateWeights = proplists:get_value(update_weights, Args, true),
    InitW = proplists:get_value(init_w, Args, undefined),
    InitialS = rand:uniform(2) - 1,
    erlang:send_after(Interval, self(), tick),
    {ok, #state{s = InitialS, max_samples = MaxSamples, r = R,
                interval = Interval, beta = Beta, b = B,
                update_weights = UpdateWeights, init_w = InitW}}.

handle_call(get_s, _From, State) ->
    {reply, {ok, State#state.s}, State};
handle_call(get_b, _From, State) ->
    {reply, State#state.b, State};
handle_call(get_state, _From, State) ->
    {reply, {State#state.s, State#state.w, State#state.p, State#state.b}, State};
handle_call({get_w, Pid}, _From, State) ->
    {reply, maps:get(Pid, State#state.w, 0.0), State};
handle_call(debug,_From,State)->
	{reply,State,State};
handle_call(_Request, _From, State) ->
    {reply, ok, State}.

handle_cast({set_s, V}, State) ->
    {noreply, State#state{s = V}};
handle_cast({set_w, Pid, W}, State) ->
    {noreply, State#state{w = (State#state.w)#{Pid => W}}};
handle_cast({set_p, Peer, Pj}, State) ->
    {noreply, State#state{p = (State#state.p)#{Peer => Pj}}};
handle_cast({set_beta, Beta}, State) ->
    {noreply, State#state{beta = Beta}};
handle_cast({set_update_weights, Bool}, State) ->
    {noreply, State#state{update_weights = Bool}};
handle_cast({clamp, V}, State) ->
    {noreply, State#state{clamp = V}};
handle_cast(unclamp, State) ->
    {noreply, State#state{clamp = undefined}};
handle_cast({set_b, B}, State) ->
    {noreply, State#state{b = B}};
handle_cast(_Request, State) ->
    {noreply, State}.

handle_broadcast(FromPid, {sync_p, TheirBp, TheirPijs, TheirWjs}, State) ->
    %% 邻居同步：把对方边际 pi 存为本地 pj；并对 pij/pji、Wij/Wji 取平均
    PM2 = (State#state.pm)#{FromPid => TheirBp},
    P = State#state.p,
    P2 = case maps:get(self(), TheirPijs, undefined) of
        undefined -> P;                                   %% 非本边，忽略
        TheirPij ->
            OurPij = maps:get(FromPid, P, TheirPij),
            P#{FromPid => (OurPij + TheirPij) / 2.0}      %% pij 与 pji 平均
    end,
    W = State#state.w,
    W2 = case maps:get(self(), TheirWjs, undefined) of
        undefined -> W;                                   %% 非本边，忽略
        TheirWij ->
            OurWij = maps:get(FromPid, W, TheirWij),
            W#{FromPid => (OurWij + TheirWij) / 2.0}      %% Wij 与 Wji 平均（对称耦合）
    end,
    {noreply, State#state{pm = PM2, p = P2, w = W2}};
handle_broadcast(FromPid, Data, State) ->
    {noreply, State#state{sj = (State#state.sj)#{FromPid => Data}}}.

handle_gossip(_FromPid, {set_beta, Beta}, State) ->
    {noreply, State#state{beta = Beta}};
handle_gossip(_FromPid, {set_b, B}, State) ->
    {noreply, State#state{b = B}};
handle_gossip(_FromPid, {set_update_weights, Bool}, State) ->
    {noreply, State#state{update_weights = Bool}};
handle_gossip(_FromPid, _Data, State) ->
    {noreply, State}.

handle_ask(_FromPid, get_s, State) ->
    {reply, State#state.s, State};
handle_ask(_FromPid, _Query, State) ->
    {noreply, State}.

handle_info(tick, State) ->
    Peers = gen_node:local_peers(),
    Sj0 = State#state.sj,
    W0 = State#state.w,
    P0 = State#state.p,
    C0 = State#state.c,
    PeerSet = sets:from_list(Peers),
    WDef = case State#state.init_w of undefined -> 0.0; V -> V end,
    InitFun = fun(Pid, {SjA, WA, PA, CA}) ->
        {SjA#{Pid => maps:get(Pid, SjA, 0)},
         WA#{Pid => maps:get(Pid, WA, WDef)},
         PA,
         CA#{Pid => maps:get(Pid, CA, 0)}}
    end,
    {Sj1, W1, P1, C1} = lists:foldl(InitFun, {Sj0, W0, P0, C0}, Peers),
    Keep = fun(Pid, _) -> sets:is_element(Pid, PeerSet) end,
    Sj = maps:filter(Keep, Sj1),
    W = maps:filter(Keep, W1),
    P = maps:filter(Keep, P1),
    C = maps:filter(Keep, C1),
    PM = maps:filter(Keep, State#state.pm),
    E = lists:sum([maps:get(Pid, Sj, 0) * maps:get(Pid, W, 0.0) || Pid <- Peers]) + State#state.b,
    Prob = 1.0 / (1.0 + math:exp(-State#state.beta * E)),
    NewS0 = case rand:uniform() < Prob of true -> 1; false -> 0 end,
    NewS = case State#state.clamp of undefined -> NewS0; Cv -> Cv end,
    C2 = maps:fold(fun(Pid, PjS, Acc) ->
        case NewS =:= 1 andalso PjS =:= 1 of
            true -> Acc#{Pid => maps:get(Pid, Acc, 0) + 1};
            false -> Acc
        end
    end, C, Sj),
    ok = gen_node:broadcast(self(), NewS),
    Sc1 = State#state.sc + NewS,
    Sc = State#state.sample_count + 1,
    case Sc >= State#state.max_samples of
        true ->
            case State#state.update_weights of
                true ->
                    AvgS = Sc1 / State#state.max_samples,
                    DeltaBi = State#state.r * (AvgS - State#state.bp),          %% δbi
                    NewB = State#state.b + DeltaBi,                            %% b 走梯度步
                    %% pi' = pi*(1+(1-pi)*δbi)；pi 初值为 0 时乘法形式无法自举，
                    %% 故首批用实测 AvgS 播种，之后才乘性更新
                    NewBp = case State#state.bp of
                        0.0 -> AvgS;
                        Bp0 -> Bp0 * (1.0 + (1.0 - Bp0) * DeltaBi)
                    end,
                    %% 概率更新（替代原 LambdaEff 线性化 EMA）：
                    %%   pij' = pij*(1 + (1-pij)*δwij + 2*(1 - pij/pj)*δbi)
                    %%   pi'  = pi *(1 + (1-pi)*δbi)
                    %% 原精确 logistic 形式（保留参考）：
                    %%   NP = 1 / (1 + (1/OldP - 1) * math:exp(-beta * (NW - OldW)))
                    {W2, P2} = maps:fold(fun(Pid, Cj, {Wacc, Pacc}) ->
                        PD = Cj / State#state.max_samples,
                        OldP = maps:get(Pid, Pacc, PD),
                        OldW = maps:get(Pid, Wacc, 0.0),
                        DeltaWij = State#state.r * (PD - OldP),                %% δwij
                        NW = OldW + DeltaWij,
                        %% pj 只来自邻居同步广播；缺失时回退 OldP，使偏置项为 0
                        Pj = maps:get(Pid, State#state.pm, OldP),
                        BiasTerm = case Pj > 0.0 of
                            true -> 2.0 * (1.0 - OldP / Pj) * DeltaBi;
                            false -> 0.0
                        end,
                        NP = OldP * (1.0 + (1.0 - OldP) * DeltaWij + BiasTerm),
                        {Wacc#{Pid => NW}, Pacc#{Pid => NP}}
                    end, {W, P}, C2),
                    ok = gen_node:broadcast(self(), {sync_p, NewBp, P2, W2}),
                    erlang:send_after(State#state.interval, self(), tick),
                    {noreply, State#state{s = NewS, sj = Sj, w = W2, p = P2, pm = PM,
                                          c = #{}, sample_count = 0,
                                          b = NewB, bp = NewBp, sc = 0}};
                false ->
                    erlang:send_after(State#state.interval, self(), tick),
                    {noreply, State#state{s = NewS, sj = Sj, w = W, p = P, pm = PM,
                                          c = #{}, sample_count = 0, sc = 0}}
            end;
        false ->
            erlang:send_after(State#state.interval, self(), tick),
            {noreply, State#state{s = NewS, sj = Sj, w = W, p = P, pm = PM,
                                  c = C2, sample_count = Sc, sc = Sc1}}
    end;
handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, _State) ->
    ok.
