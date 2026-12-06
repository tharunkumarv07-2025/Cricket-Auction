import re

import server


def test_dashboard_and_arena_expose_continue_and_requested_host_controls():
    response = server.app.test_client().get("/")
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    for element_id in (
        "continue-section",
        "continue-list",
        "post-auction-section",
        "post-auction-list",
        "continue-toggle",
        "resume-modal",
        "host-timer",
        "bid-amount",
        "timer-text",
        "host-remove-team",
        "host-remove-team-button",
        "room-divider",
        "auction-main",
        "side-panel",
        "room-chat-form",
        "room-chat-input",
        "room-chat-window",
        "room-chat-toggle",
        "my-squad-panel",
        "squads-panel",
        "unsold-panel",
        "unsold-search",
        "unsold-role-filter",
        "post-auction-participant-list",
        "post-auction-squad-count",
        "post-auction-squads-empty",
        "playing-search",
        "join-spectator",
        "host-spectator",
        "spectator-count",
        "hero-browse-players",
        "nav-browse-players",
        "player-browser-modal",
        "player-category-tabs",
        "player-browser-search",
        "player-browser-role",
        "player-browser-list",
    ):
        assert f'id="{element_id}"' in html
    assert 'id="leave-room" type="button"' in html
    assert '<i class="fa-solid fa-arrow-right-from-bracket"></i> Leave</button>' in html
    assert 'if (!await showActionDialog({' in html
    assert 'Your team will be released and its players returned to Unsold.' in html
    assert 'id="action-dialog" role="alertdialog"' in html
    assert 'confirmLabel: "Yes, leave"' in html
    assert 'class="player-browser-table"' in html
    assert '>Teams <span class="tab-count" id="participant-count">(0)</span>' in html
    assert '$("#participant-count").textContent = `(${playingTeams})`;' in html
    assert "Restart bid" not in html
    assert 'id="host-remove-player"' not in html


def test_post_auction_workspace_and_lineup_controls_are_present():
    response = server.app.test_client().get("/")
    html = response.get_data(as_text=True)
    trade_tab = re.search(r'<button class="post-auction-tab active" id="trade-tab"[^>]*>', html).group()
    history_tab = re.search(r'<button class="post-auction-tab" id="history-tab"[^>]*>', html).group()
    assert 'data-post-panel="trade-center-panel"' in trade_tab
    assert 'data-post-panel="trade-history-panel"' in history_tab
    assert 'id="post-auction-workspace" class="post-auction-workspace" hidden' in html
    assert 'id="lineup-roster"' in html
    assert 'id="lineup-impact-player"' in html
    assert 'id="lineup-impact-field"' in html
    assert 'id="submit-lineup"' in html
    assert 'id="incoming-trade-proposals"' in html
    assert 'id="incoming-trade-count"' in html
    assert 'const incomingProposals = proposals.filter((proposal) =>' in html
    assert '$("#post-auction-workspace").addEventListener("click"' in html
    assert '$("#lineup-impact-field").hidden = !isIpl;' in html
    assert '"Select exactly 11 players from your current squad."' in html
    assert 'renderSquadCards($("#post-auction-participant-list"), otherTeams, false, true);' in html
    assert "const lockedLineup = showLockedLineup && participant.lineup?.submitted;" in html
    assert 'View Playing XI (${lineupCount})' in html
    assert '.map((playerId) => participant.squad.find((player) => player.id === playerId))' in html
    assert 'id="squad-modal" role="dialog" aria-modal="true"' in html
    assert 'function openTeamSquad(participantId)' in html
    assert 'openModal("squad-modal");' in html
    assert 'openTeamSquad(button.dataset.viewSquad);' in html
    assert 'post-auction-participant-list").addEventListener("click"' in html
    assert 'const postAuction = roomState.status === "finished";' in html
    assert '$("#post-auction-workspace").hidden = !postAuction;' in html
    assert 'callSocket("save_lineup"' in html
    assert 'control("skip_trade")' in html
    assert 'id="host-trade-start"' in html and 'id="host-trade-close"' in html
    assert 'id="host-trade-skip"' in html
    assert 'id="trade-duration"' not in html
    assert 'localTradeDeadline' not in html
    assert 'control("start_trade")' in html
    assert "The host can close it when ready." in html
    assert "up to five overseas players" in html
    assert "No players requested (gift)" in html
    assert "--auction-main-min: 465px;" in html
    assert "--side-panel-min: 390px;" in html
    assert "list.classList.toggle(\"participant-grid\", sideWidth >= 640 && otherTeams >= 5);" in html
    assert 'role="separator" aria-orientation="vertical"' in html
    assert 'aria-label="Resize auction and information panels"' in html
    assert 'roomDivider.addEventListener("pointerdown"' in html
    assert 'roomDivider.addEventListener("keydown"' in html
    assert "Base price <b>${formatPrice(player.base_price)}</b>" in html
    assert "Maximum bid <b>${formatPrice(roomState.max_bid)}</b>" in html
    assert '<small>CURRENT BID</small>' in html
    assert "control-pause" in html and "control-resume" in html
    assert "Math.max(1, Math.ceil(seconds))" in html
    assert '"PROCESSING LAST BIDS"' in html
    assert "player_id: roomState.current_player.id" in html
    assert "localDeadline <= Date.now()" in html
    assert 'roomState.bid_grace_seconds || 1' in html
    assert "seconds.toFixed(1)" not in html
    assert '[5, 10].forEach((amount) =>' in html
    assert 'option.disabled = amount <= minimumBid' in html
    assert '|| amount >= Number(roomState.max_bid)' in html
    assert '|| amount > Number(viewer?.purse || 0)' in html
    assert 'bid_amount: Number(directBid)' in html
    assert "Quick bid (optional)" not in html
    assert 'new Option("Quick bid", "")' in html
    assert 'aria-label="Filter unsold players by role"' in html
    assert 'placeholder="Search teams or players"' in html
    assert "function applyPlayingSearch()" in html
    assert "function renderPostAuctionGames()" in html
    assert '$("#post-auction-list").addEventListener("click"' in html
    assert 'const postAuctionSessionsKey = "pavilion-post-auctions";' in html
    assert "player.role === unsoldRoleFilter" in html
    assert 'Join as a spectator' in html
    assert "claim_team" not in html
    assert 'class="player-browser-card"' not in html
    assert 'class="player-browser-price"' not in html
    assert "playerRoleCode(player.role)" in html
    assert "playerCountryCode(player.country)" in html
    assert 'fetch(`/api/catalog/${encodeURIComponent(modeId)}`)' in html
    assert "room.removed_participant_ids?.includes(saved.participant_id)" in html
    assert 'removeContinueSession(session);' in html
    assert 'return "Spectator"' in html
    assert 'return "Squad full"' in html
    assert 'return "Overseas full"' in html
    assert 'return "Purse too low"' in html
    stage_start = html.index('<div class="player-stage" id="player-stage">')
    bidding_start = html.index('<div class="bidding-bar">', stage_start)
    player_stage = html[stage_start:bidding_start]
    assert 'id="timer-label"' in player_stage
    assert 'id="timer-text"' in player_stage
    assert '<small>CURRENT BID</small><strong>—</strong>' in player_stage
    bidding_end = html.index('<div class="result-banner"', bidding_start)
    bidding_bar = html[bidding_start:bidding_end]
    assert 'id="timer-text"' not in bidding_bar
    assert 'class="stage-metric stage-timer"' in html
    assert 'font: 800 clamp(30px, 2.7vw, 42px)' in html


def test_room_invite_has_clipboard_fallback():
    response = server.app.test_client().get("/")
    html = response.get_data(as_text=True)
    assert 'async function copyTextToClipboard(text)' in html
    assert 'window.isSecureContext && navigator.clipboard?.writeText' in html
    assert 'document.execCommand("copy")' in html
    assert 'const roomCodeToCopy = roomState.code;' in html
    assert 'copyTextToClipboard(roomCodeToCopy)' in html
    assert 'title: "Copy room code"' in html
    assert 'inputValue: roomCodeToCopy' in html
    assert 'confirmLabel: "Done"' in html
    assert "Invite link copied to clipboard." not in html


def test_destructive_actions_and_trade_rejection_use_styled_dialogs():
    response = server.app.test_client().get("/")
    html = response.get_data(as_text=True)
    assert 'title: `Remove ${teamDisplay(target)}?`' in html
    assert 'confirmLabel: "Yes, remove"' in html
    assert 'title: "End the auction?"' in html
    assert 'confirmLabel: "Yes, end auction"' in html
    assert 'title: "Reject this trade?"' in html
    assert 'inputValue: ""' in html
    assert 'window.confirm(' not in html
    assert 'window.prompt(' not in html


def test_arena_uses_current_divider_without_stale_panel_resizer_calls():
    response = server.app.test_client().get("/")
    html = response.get_data(as_text=True)
    assert 'id="room-divider"' in html
    assert 'id="panel-resizer"' not in html
    assert "initializePanelResizer();" not in html
    assert "setPanelWidth(" not in html


def test_bid_updates_only_rerender_the_player_and_bid_controls():
    response = server.app.test_client().get("/")
    html = response.get_data(as_text=True)
    handler = html.split('socket.on("bid_update", (update) => {', 1)[1].split(
        "});", 1
    )[0]
    assert "roomState = { ...roomState, ...update };" in handler
    assert "renderPlayer();" in handler
    assert "renderControls();" in handler
    assert "renderRoom();" not in handler
