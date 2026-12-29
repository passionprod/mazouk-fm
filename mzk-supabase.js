/* MAZOUK.FM · connexion du site à Supabase
   Fournit window.claude.use('user' | 'db' | 'room' | 'downloads') avec la même interface que le prototype. */
(function () {
  "use strict";
  const SUPA_URL = 'https://ikxiwqswnxcogqouirsn.supabase.co';
  const SUPA_KEY = 'sb_publishable_6sDYan7HdiAEyQqcMfOEJA_VbvkM5id'; // clé publique (jamais la clé secrète ici)

  if (!window.supabase || !window.supabase.createClient) { console.warn('Supabase non chargé'); return; }
  const sb = window.supabase.createClient(SUPA_URL, SUPA_KEY, { auth: { persistSession: true, autoRefreshToken: true, detectSessionInUrl: true } });
  window.mzkSupabase = sb;

  const ready = sb.auth.getSession().then(r => (r.data && r.data.session) || null).catch(() => null);
  const uid = async () => { const s = await ready; return s ? s.user.id : null; };
  /* recharger UNIQUEMENT si la personne connectée change vraiment (connexion ou déconnexion), jamais en boucle */
  ready.then((s0) => {
    const uid0 = s0 ? s0.user.id : null;
    sb.auth.onAuthStateChange((ev, s) => {
      const uid1 = s && s.user ? s.user.id : null;
      if (uid1 === uid0) return;
      try { const k = 'mzk_reload'; const last = Number(sessionStorage.getItem(k) || 0); if (Date.now() - last < 10000) return; sessionStorage.setItem(k, String(Date.now())); } catch (e) {}
      if (/access_token|code=/.test(location.hash + location.search)) history.replaceState(null, '', location.pathname);
      location.reload();
    });
  });

  /* ---------- Utilisateur ---------- */
  let adminP = null;
  const user = {
    id: uid,
    async isOwner() {
      if (!adminP) adminP = (async () => { const id = await uid(); if (!id) return false; const { data } = await sb.from('admins').select('user_id').eq('user_id', id).maybeSingle(); return !!data; })().catch(() => false);
      return adminP;
    },
    async canEdit() { return user.isOwner(); },
    async can() { return !!(await uid()); },
    async profiles(ids) {
      const out = {}; const list = (ids || []).filter(Boolean);
      if (!list.length) return out;
      const { data } = await sb.from('profiles').select('id,name').in('id', list);
      (data || []).forEach(p => out[p.id] = { name: p.name });
      return out;
    }
  };

  /* ---------- Base de documents ---------- */
  const err = (e) => { const x = new Error((e && e.message) || 'erreur'); if (e && (e.code === '42501' || /row-level security/i.test(e.message || ''))) x.code = 'invalid_argument'; if (e && e.code === '23514') x.code = 'quota_exceeded'; return x; };
  const snapDoc = (id, data) => ({ id, exists: data !== undefined, data: () => data });
  let chanN = 0;
  function watchCol(col, onRows) {
    const ch = sb.channel('docs-' + col + '-' + (++chanN))
      .on('postgres_changes', { event: '*', schema: 'public', table: 'docs', filter: 'col=eq.' + col }, onRows)
      .subscribe();
    return () => sb.removeChannel(ch);
  }
  const db = {
    collection(col) {
      return {
        onSnapshot(cb, onErr) {
          const rows = new Map();
          const emit = () => cb({ docs: [...rows.entries()].map(([id, d]) => snapDoc(id, d)) });
          let alive = true;
          sb.from('docs').select('id,data').eq('col', col).limit(5000).then(({ data, error }) => {
            if (!alive) return; if (error) { onErr && onErr(err(error)); return; }
            (data || []).forEach(r => rows.set(r.id, r.data)); emit();
          });
          const stop = watchCol(col, (p) => {
            if (p.eventType === 'DELETE') { if (p.old && p.old.id) rows.delete(p.old.id); }
            else if (p.new) rows.set(p.new.id, p.new.data);
            emit();
          });
          return () => { alive = false; stop(); };
        }
      };
    },
    doc(path) {
      const i = path.indexOf('/'); const col = path.slice(0, i), id = path.slice(i + 1);
      return {
        async set(data) { const { error } = await sb.from('docs').upsert({ col, id, data, updated_at: new Date().toISOString() }); if (error) throw err(error); },
        async update(data) {
          const { data: cur } = await sb.from('docs').select('data').eq('col', col).eq('id', id).maybeSingle();
          const { error } = await sb.from('docs').upsert({ col, id, data: Object.assign({}, cur ? cur.data : {}, data), updated_at: new Date().toISOString() }); if (error) throw err(error);
        },
        async delete() { const { error } = await sb.from('docs').delete().eq('col', col).eq('id', id); if (error) throw err(error); },
        onSnapshot(cb, onErr) {
          let alive = true;
          sb.from('docs').select('data').eq('col', col).eq('id', id).maybeSingle().then(({ data, error }) => {
            if (!alive) return; if (error) { onErr && onErr(err(error)); return; }
            cb(snapDoc(id, data ? data.data : undefined));
          });
          const stop = watchCol(col, (p) => {
            const r = p.eventType === 'DELETE' ? p.old : p.new; if (!r || r.id !== id) return;
            cb(snapDoc(id, p.eventType === 'DELETE' ? undefined : p.new.data));
          });
          return () => { alive = false; stop(); };
        }
      };
    }
  };

  /* ---------- Présence : auditeurs en direct ---------- */
  const key = (() => { try { let k = sessionStorage.getItem('mzk_peer'); if (!k) { k = Math.random().toString(36).slice(2) + Date.now().toString(36); sessionStorage.setItem('mzk_peer', k); } return k; } catch (e) { return Math.random().toString(36).slice(2); } })();
  let roomCh = null, roomJoined = null, peerCbs = [], lastState = {};
  function joinRoom() {
    if (roomJoined) return roomJoined;
    roomCh = sb.channel('mzk-antenne', { config: { presence: { key } } });
    roomCh.on('presence', { event: 'sync' }, () => {
      const st = roomCh.presenceState(); const peers = [];
      Object.values(st).forEach(arr => { const m = arr[arr.length - 1]; if (m) peers.push({ kind: 'viewer', presence: m.presence || {} }); });
      peerCbs.forEach(f => { try { f({ peers }); } catch (e) {} });
    });
    roomJoined = new Promise((res) => roomCh.subscribe((s) => { if (s === 'SUBSCRIBED') res(); }));
    return roomJoined;
  }
  const room = {
    onPeers(cb) { peerCbs.push(cb); joinRoom(); return () => { peerCbs = peerCbs.filter(f => f !== cb); }; },
    async presence(p) { lastState = p || {}; await joinRoom(); await roomCh.track({ presence: lastState }); }
  };

  /* ---------- Téléchargements ---------- */
  const downloads = {
    async save({ filename, data }) {
      const blob = data instanceof Blob ? data : new Blob([data], { type: /\.csv$/i.test(filename) ? 'text/csv;charset=utf-8' : 'application/octet-stream' });
      const a = document.createElement('a'); a.href = URL.createObjectURL(blob); a.download = filename; document.body.appendChild(a); a.click();
      setTimeout(() => { URL.revokeObjectURL(a.href); a.remove(); }, 1000);
    }
  };

  window.claude = { async use(name) { return { user, db, room, downloads }[name] || Promise.reject(new Error('indisponible')); } };

  /* ---------- Connexion / profil ---------- */
  const esc = s => String(s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  function modal(html, onSubmit) {
    const d = document.createElement('div'); d.className = 'mzk-modal'; d.setAttribute('role', 'dialog'); d.setAttribute('aria-modal', 'true');
    d.innerHTML = '<form class="mzk-card">' + html + '</form>';
    const close = () => d.remove();
    d.addEventListener('click', e => { if (e.target === d || e.target.closest('[data-close]')) close(); });
    d.querySelector('form').addEventListener('submit', async e => { e.preventDefault(); await onSubmit(d, close); });
    document.body.appendChild(d); const f = d.querySelector('input'); f && f.focus();
    return d;
  }
  window.mzkLogin = function () {
    modal('<h3>Se connecter</h3><p>Recevez un lien de connexion par e-mail. Pas de mot de passe.</p>' +
      '<input type="email" name="email" required autocomplete="email" placeholder="votre@email.com">' +
      '<div class="mzk-row"><button type="button" class="btn small" data-close>Annuler</button><button class="btn small light">Recevoir le lien</button></div><p class="mzk-msg"></p>',
      async (d) => {
        const email = d.querySelector('input').value.trim(); const msg = d.querySelector('.mzk-msg');
        msg.textContent = 'Envoi…';
        const { error } = await sb.auth.signInWithOtp({ email, options: { emailRedirectTo: location.origin + location.pathname } });
        msg.textContent = error ? 'Envoi impossible pour le moment. Réessayez dans une minute.' : 'C’est envoyé ! Ouvrez le lien reçu sur cet appareil.';
      });
  };
  window.mzkProfile = function (current) {
    modal('<h3>Votre nom</h3><p>C’est le nom affiché avec vos souvenirs et propositions.</p>' +
      '<input name="name" maxlength="60" required value="' + esc(current || '') + '" placeholder="Prénom ou pseudo">' +
      '<div class="mzk-row"><button type="button" class="btn small" data-logout>Se déconnecter</button><button class="btn small light">Enregistrer</button></div>',
      async (d, close) => {
        const id = await uid(); const name = d.querySelector('input').value.trim().slice(0, 60); if (!id || !name) return;
        await sb.from('profiles').upsert({ id, name }); close(); location.reload();
      }).querySelector('[data-logout]').addEventListener('click', async () => { await sb.auth.signOut(); });
  };
  /* rendu de la zone « who » dans l'en-tête */
  window.mzkWho = async function (el, isAdmin) {
    const id = await uid();
    if (!id) { el.innerHTML = '<button class="linkbtn" type="button">Se connecter</button>'; el.querySelector('button').onclick = window.mzkLogin; return; }
    const { data } = await sb.from('profiles').select('name').eq('id', id).maybeSingle();
    const name = data && data.name;
    el.innerHTML = '<button class="linkbtn quiet" type="button">' + esc(name || 'Choisir mon nom') + (isAdmin ? ' · équipe' : '') + '</button>';
    el.querySelector('button').onclick = () => window.mzkProfile(name);
    if (!name) window.mzkProfile('');
  };
})();
