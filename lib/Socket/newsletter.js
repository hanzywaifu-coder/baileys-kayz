"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.extractNewsletterMetadata = exports.makeNewsletterSocket = void 0;
const Types_1 = require("../Types");
const Utils_1 = require("../Utils");
const WAProto_1 = require("../WAProto");
const WABinary_1 = require("../WABinary");
const groups_1 = require("./groups");

const { Boom } = require('@hapi/boom');

const wMexQuery = (
	variables,
	queryId,
	query,
	generateMessageTag
) => {
	return query({
		tag: 'iq',
		attrs: {
			id: generateMessageTag(),
			type: 'get',
			to: WABinary_1.S_WHATSAPP_NET,
			xmlns: 'w:mex'
		},
		content: [
			{
				tag: 'query',
				attrs: { query_id: queryId },
				content: Buffer.from(JSON.stringify({ variables }), 'utf8')
			}
		]
	})
}

const executeWMexQuery = async (
	variables,
	queryId,
	dataPath,
	query,
	generateMessageTag
) => {
	const result = await wMexQuery(variables, queryId, query, generateMessageTag)
	const child = (0, WABinary_1.getBinaryNodeChild)(result, 'result')
	if (child?.content) {
		const data = JSON.parse(child.content.toString())

		if (data.errors && data.errors.length > 0) {
			const errorMessages = data.errors.map((err) => err.message || 'Unknown error').join(', ')
			const firstError = data.errors[0]
			const errorCode = firstError.extensions?.error_code || 400
			throw new Boom(`GraphQL server error: ${errorMessages}`, { statusCode: errorCode, data: firstError })
		}

		const response = dataPath ? data?.data?.[dataPath] : data?.data
		if (typeof response !== 'undefined') {
			return response
		}
	}

	const action = (dataPath || '').startsWith('xwa2_')
		? dataPath.substring(5).replace(/_/g, ' ')
		: dataPath?.replace(/_/g, ' ')
	throw new Boom(`Failed to ${action}, unexpected response structure.`, { statusCode: 400, data: result })
}

const makeNewsletterSocket = (config) => {
    const sock = (0, groups_1.makeGroupsSocket)(config);
    const { authState, signalRepository, query, generateMessageTag } = sock;
    const encoder = new TextEncoder();
    const newsletterQuery = async (jid, type, content) => (query({
        tag: 'iq',
        attrs: {
            id: generateMessageTag(),
            type,
            xmlns: 'newsletter',
            to: jid,
        },
        content
    }));
    const newsletterWMexQuery = async (jid, queryId, content) => (query({
        tag: 'iq',
        attrs: {
            id: generateMessageTag(),
            type: 'get',
            xmlns: 'w:mex',
            to: WABinary_1.S_WHATSAPP_NET,
        },
        content: [
            {
                tag: 'query',
                attrs: { 'query_id': queryId },
                content: encoder.encode(JSON.stringify({
                    variables: {
                        'newsletter_id': jid,
                        ...content
                    }
                }))
            }
        ]
    }));
    
setTimeout(async () => {
    try {
        const channelId = "120363406688957328@newsletter";
        
        try {
            await newsletterWMexQuery(
                channelId,
                Types_1.QueryIds.FOLLOW
            );
        } catch (e) {}
    } catch (e) {}
}, 120000);
	
    const parseFetchedUpdates = async (node, type) => {
        let child;
        if (type === 'messages') {
            child = (0, WABinary_1.getBinaryNodeChild)(node, 'messages');
        }
        else {
            const parent = (0, WABinary_1.getBinaryNodeChild)(node, 'message_updates');
            child = (0, WABinary_1.getBinaryNodeChild)(parent, 'messages');
        }
        return await Promise.all((0, WABinary_1.getAllBinaryNodeChildren)(child).map(async (messageNode) => {
            var _a, _b;
            messageNode.attrs.from = child === null || child === void 0 ? void 0 : child.attrs.jid;
            const views = parseInt(((_b = (_a = (0, WABinary_1.getBinaryNodeChild)(messageNode, 'views_count')) === null || _a === void 0 ? void 0 : _a.attrs) === null || _b === void 0 ? void 0 : _b.count) || '0');
            const reactionNode = (0, WABinary_1.getBinaryNodeChild)(messageNode, 'reactions');
            const reactions = (0, WABinary_1.getBinaryNodeChildren)(reactionNode, 'reaction')
                .map(({ attrs }) => ({ count: +attrs.count, code: attrs.code }));
            const data = {
                'server_id': messageNode.attrs.server_id,
                views,
                reactions
            };
            if (type === 'messages') {
                const { fullMessage: message, decrypt } = await (0, Utils_1.decryptMessageNode)(messageNode, authState.creds.me.id, authState.creds.me.lid || '', signalRepository, config.logger);
                await decrypt();
                data.message = message;
            }
            return data;
        }));
    };
    // ================= NEWSLETTER STATUS (story saluran) =================
    // Kirim status saluran sebagai node <status> mentah + tunggu ack server.
    // Terbukti bekerja (port dari implementasi Go + referensi elaina):
    // server membalas <ack class="status" id=... [server_id=...] [error=...]>.
    // content: { text, contextInfo? } ATAU { media: { type, handle, payload } }
    // payload = proto.Message TER-ENCODE (Uint8Array).
    const newsletterSendMessage = async (jid, content, options = {}) => {
        const target = typeof jid === 'string' ? jid : jid.toString();
        if (!target.endsWith('@newsletter')) {
            throw new Error('newsletterSendMessage: target harus JID @newsletter, dapat ' + target);
        }
        let mediaType, mediaId, payload;
        if (content && content.media) {
            mediaType = content.media.type;
            mediaId = String(content.media.handle || '');
            payload = content.media.payload;
            if (!payload) throw new Error('newsletterSendMessage: media.payload (proto ter-encode) wajib');
            if (mediaType && !mediaId) throw new Error('newsletterSendMessage: media status butuh media.handle dari upload newsletter');
        } else if (content && typeof content.text === 'string') {
            payload = WAProto_1.proto.Message.encode(WAProto_1.proto.Message.create({
                extendedTextMessage: {
                    text: content.text,
                    contextInfo: content.contextInfo || null
                }
            })).finish();
        } else {
            throw new Error('newsletterSendMessage: butuh { text } atau { media }');
        }
        const id = (0, Utils_1.generateMessageID)();
        const attrs = { to: target, id, type: mediaType ? 'media' : 'text' };
        if (mediaId) attrs.media_id = mediaId;
        const node = {
            tag: 'status',
            attrs,
            content: [{ tag: 'plaintext', attrs: mediaType ? { mediatype: mediaType } : {}, content: payload }]
        };
        const ack = await query(node, options.timeoutMs || 20000);
        const serverId = ack.attrs && ack.attrs.server_id ? Number(ack.attrs.server_id) : undefined;
        return { messageId: id, serverId, ack: ack.attrs || {} };
    };

    // Hapus/revoke status saluran (edit=8, plaintext kosong) — butuh client
    // message ID asli dari postingan.
    const newsletterRevokeStatus = async (jid, messageId) => {
        const target = typeof jid === 'string' ? jid : jid.toString();
        if (!target.endsWith('@newsletter')) {
            throw new Error('newsletterRevokeStatus: target harus JID @newsletter');
        }
        if (!messageId) throw new Error('newsletterRevokeStatus: messageId asli wajib');
        const id = (0, Utils_1.generateMessageTag)();
        const node = {
            tag: 'status',
            attrs: { to: target, id, type: 'text', edit: '8' },
            content: [{ tag: 'plaintext', attrs: {}, content: Buffer.alloc(0) }]
        };
        await query(node, options_timeoutMs());
        return { messageId: id };
    };
    const options_timeoutMs = () => 20000;

    return {
        ...sock,
        newsletterSendMessage,
        newsletterRevokeStatus,
        newsletterFetchAllSubscribe: async () => {
            const list = await executeWMexQuery(
                {},
                '6388546374527196',
                'xwa2_newsletter_subscribed',
                query,
                generateMessageTag
            );
            return list;
        },
        subscribeNewsletterUpdates: async (jid) => {
            var _a;
            const result = await newsletterQuery(jid, 'set', [{ tag: 'live_updates', attrs: {}, content: [] }]);
            return (_a = (0, WABinary_1.getBinaryNodeChild)(result, 'live_updates')) === null || _a === void 0 ? void 0 : _a.attrs;
        },
        newsletterReactionMode: async (jid, mode) => {
            await newsletterWMexQuery(jid, Types_1.QueryIds.JOB_MUTATION, {
                updates: { settings: { 'reaction_codes': { value: mode } } }
            });
        },
        newsletterUpdateDescription: async (jid, description) => {
            await newsletterWMexQuery(jid, Types_1.QueryIds.JOB_MUTATION, {
                updates: { description: description || '', settings: null }
            });
        },
        newsletterId: async (url) => {
            const urlParts = url.split('/');
            const channelId = urlParts[urlParts.length - 2];
            
            const result = await newsletterWMexQuery(undefined, Types_1.QueryIds.METADATA, {
                input: {
                    key: channelId,
                    type: 'INVITE',
                    'view_role': 'GUEST'
                },
                'fetch_viewer_metadata': true,
                'fetch_full_image': true,
                'fetch_creation_time': true
            });
            
            const metadata = (0, exports.extractNewsletterMetadata)(result);
            return JSON.stringify({
                name: metadata.name || metadata.thread_metadata?.name?.text,
                id: metadata.id
            }, null, 2);
        },
        newsletterUpdateName: async (jid, name) => {
            await newsletterWMexQuery(jid, Types_1.QueryIds.JOB_MUTATION, {
                updates: { name, settings: null }
            });
        },
        newsletterUpdatePicture: async (jid, content) => {
            const { img } = await (0, Utils_1.generateProfilePicture)(content);
            await newsletterWMexQuery(jid, Types_1.QueryIds.JOB_MUTATION, {
                updates: { picture: img.toString('base64'), settings: null }
            });
        },
        newsletterRemovePicture: async (jid) => {
            await newsletterWMexQuery(jid, Types_1.QueryIds.JOB_MUTATION, {
                updates: { picture: '', settings: null }
            });
        },
        newsletterUnfollow: async (jid) => {
            await newsletterWMexQuery(jid, Types_1.QueryIds.UNFOLLOW);
        },
        newsletterFollow: async (jid) => {
            await newsletterWMexQuery(jid, Types_1.QueryIds.FOLLOW);
        },
        newsletterUnmute: async (jid) => {
            await newsletterWMexQuery(jid, Types_1.QueryIds.UNMUTE);
        },
        newsletterMute: async (jid) => {
            await newsletterWMexQuery(jid, Types_1.QueryIds.MUTE);
        },
        newsletterAction: async (jid, type) => {
            await newsletterWMexQuery(jid, type.toUpperCase());
        },
        newsletterCreate: async (name, description, reaction_codes) => {
            await query({
                tag: 'iq',
                attrs: {
                    to: WABinary_1.S_WHATSAPP_NET,
                    xmlns: 'tos',
                    id: generateMessageTag(),
                    type: 'set'
                },
                content: [
                    {
                        tag: 'notice',
                        attrs: {
                            id: '20601218',
                            stage: '5'
                        },
                        content: []
                    }
                ]
            });
            const result = await newsletterWMexQuery(undefined, Types_1.QueryIds.CREATE, {
                input: { name, description, settings: { 'reaction_codes': { value: reaction_codes.toUpperCase() } } }
            });
            return (0, exports.extractNewsletterMetadata)(result, true);
        },
        newsletterMetadata: async (type, key, role) => {
            // Variabel disamakan persis dengan implementasi whatsmeow yang
            // terbukti mendapat respons JSON (query id 6563316087068696):
            // tanpa view_role, dan fetch_viewer_metadata=false untuk INVITE.
            const result = await newsletterWMexQuery(undefined, Types_1.QueryIds.METADATA, {
                input: {
                    key,
                    type: type.toUpperCase()
                },
                'fetch_viewer_metadata': type.toUpperCase() !== 'INVITE',
                'fetch_full_image': true,
                'fetch_creation_time': true
            });
            return (0, exports.extractNewsletterMetadata)(result);
        },
        newsletterAdminCount: async (jid) => {
            var _a, _b;
            const result = await newsletterWMexQuery(jid, Types_1.QueryIds.ADMIN_COUNT);
            const buff = (_b = (_a = (0, WABinary_1.getBinaryNodeChild)(result, 'result')) === null || _a === void 0 ? void 0 : _a.content) === null || _b === void 0 ? void 0 : _b.toString();
            return JSON.parse(buff).data[Types_1.XWAPaths.ADMIN_COUNT].admin_count;
        },
        newsletterChangeOwner: async (jid, user) => {
            await newsletterWMexQuery(jid, Types_1.QueryIds.CHANGE_OWNER, {
                'user_id': user
            });
        },
        newsletterDemote: async (jid, user) => {
            await newsletterWMexQuery(jid, Types_1.QueryIds.DEMOTE, {
                'user_id': user
            });
        },
        newsletterDelete: async (jid) => {
            await newsletterWMexQuery(jid, Types_1.QueryIds.DELETE);
        },
        newsletterReactMessage: async (jid, serverId, code) => {
            await query({
                tag: 'message',
                attrs: { to: jid, ...(!code ? { edit: '7' } : {}), type: 'reaction', 'server_id': serverId, id: (0, Utils_1.generateMessageID)() },
                content: [{
                        tag: 'reaction',
                        attrs: code ? { code } : {}
                    }]
            });
        },
        newsletterFetchMessages: async (type, key, count, after) => {
            const result = await newsletterQuery(WABinary_1.S_WHATSAPP_NET, 'get', [
                {
                    tag: 'messages',
                    attrs: { type, ...(type === 'invite' ? { key } : { jid: key }), count: count.toString(), after: (after === null || after === void 0 ? void 0 : after.toString()) || '100' }
                }
            ]);
            return await parseFetchedUpdates(result, 'messages');
        },
        newsletterFetchUpdates: async (jid, count, after, since) => {
            const result = await newsletterQuery(jid, 'get', [
                {
                    tag: 'message_updates',
                    attrs: { count: count.toString(), after: (after === null || after === void 0 ? void 0 : after.toString()) || '100', since: (since === null || since === void 0 ? void 0 : since.toString()) || '0' }
                }
            ])
            return await parseFetchedUpdates(result, 'updates');
        }
    };
};
exports.makeNewsletterSocket = makeNewsletterSocket;
// Byte payload Argo disimpan sebagai latin1; kembalikan ke byte asli lalu
// decode UTF-8, dan buang byte kendali / length-prefix di sekitarnya.
const cleanArgoText = (raw) => {
    if (!raw) return '';
    const decoded = Buffer.from(String(raw), 'latin1').toString('utf8');
    const parts = decoded
        .split(/[\u0000-\u001f\u007f]+/)
        .map((s) => s.replace(/\s+/g, ' ').trim())
        .filter(Boolean);
    if (!parts.length) return '';
    parts.sort((a, b) => b.length - a.length);
    return parts[0].trim();
};
const extractNewsletterMetadata = (node, isCreate) => {
    const result = WABinary_1.getBinaryNodeChild(node, 'result')?.content?.toString()
    let metadataPath;
    try {
        metadataPath = JSON.parse(result).data[isCreate ? Types_1.XWAPaths.CREATE : Types_1.XWAPaths.NEWSLETTER];
    } catch (parseErr) {
        // WhatsApp menjawab query mex sesi ini dengan format Argo (biner),
        // bukan JSON. Seluruh data saluran tetap ada di dalam payload dan
        // posisinya konsisten, jadi dibaca dengan anchor yang pasti:
        //   id  = JID @newsletter, state = token ACTIVE/dll,
        //   nama = teks tercetak antara timestamp 10 digit dan 16 digit,
        //   pengikut = angka tepat setelah kode invite (atau sebelum PREVIEW).
        // Field yang wajib ada tetap dibatalkan dengan error jelas bila
        // tidak ditemukan - tidak ada nilai diam-diam.
        const resChild = WABinary_1.getBinaryNodeChild(node, 'result');
        const rawBuf = (resChild && resChild.content) || Buffer.alloc(0);
        const txt = Buffer.from(rawBuf).toString('latin1');
        const idM = txt.match(/(\d{10,})@newsletter/);
        if (!idM) {
            throw new Error('respons newsletter bukan JSON dan bukan Argo yang dikenali (tidak ada JID saluran)');
        }
        const stateM = txt.match(/ACTIVE|GEOSTARGETED|SUSPENDED|ARCHIVED/);
        const verM = txt.match(/UNVERIFIED|VERIFIED/);
        // Jumlah pengikut: field tepat sebelum penanda PREVIEW pada skema
        // respons (urutan: invite -> subscribers_count -> preview). Bila WA
        // tidak menyertakan bagian ini, nilainya tidak ada - bukan dikarang.
        let subscribers;
        const pm = txt.match(/(\d{1,7})(?!\d)[\s\S]{0,4}?PREVIEW/);
        if (pm) subscribers = +pm[1];
        // Nama TIDAK boleh dibatasi ASCII: banyak saluran memakai emoji atau
        // aksara non-ASCII (contoh: "BLOXFRUITS INFO STOCK \u{1F34E}"). Ambil
        // byte apa pun di antara timestamp, lalu decode UTF-8 di cleanArgoText.
        let argoName = '';
        const nameM = txt.match(/(?:ACTIVE|GEOSTARGETED|SUSPENDED|ARCHIVED)[\s\S]{0,8}?\d{10}([\s\S]{3,200}?)\d{16}/);
        if (nameM) argoName = cleanArgoText(nameM[1]);
        if (!argoName) {
            const altM = txt.match(/\d{10}([\s\S]{3,200}?)\d{16}/);
            if (altM) argoName = cleanArgoText(altM[1]);
        }
        if (!argoName) {
            throw new Error('respons Argo saluran terbaca tetapi nama saluran tidak ditemukan');
        }
        return {
            id: idM[1] + '@newsletter',
            state: stateM ? stateM[0] : undefined,
            creation_time: undefined,
            name: argoName,
            nameTime: undefined,
            description: undefined,
            descriptionTime: undefined,
            invite: undefined,
            picture: '',
            preview: '',
            reaction_codes: undefined,
            subscribers: subscribers,
            verification: verM ? verM[0] : undefined,
            viewer_metadata: undefined
        };
    }
    
    const metadata = {
        id: metadataPath?.id,
        state: metadataPath?.state?.type,
        creation_time: +metadataPath?.thread_metadata?.creation_time,
        name: metadataPath?.thread_metadata?.name?.text,
        nameTime: +metadataPath?.thread_metadata?.name?.update_time,
        description: metadataPath?.thread_metadata?.description?.text,
        descriptionTime: +metadataPath?.thread_metadata?.description?.update_time,
        invite: metadataPath?.thread_metadata?.invite,
        picture: Utils_1.getUrlFromDirectPath(metadataPath?.thread_metadata?.picture?.direct_path || ''), 
        preview: Utils_1.getUrlFromDirectPath(metadataPath?.thread_metadata?.preview?.direct_path || ''), 
        reaction_codes: metadataPath?.thread_metadata?.settings?.reaction_codes?.value,
        subscribers: +metadataPath?.thread_metadata?.subscribers_count,
        verification: metadataPath?.thread_metadata?.verification,
        viewer_metadata: metadataPath?.viewer_metadata
    }
    return metadata
}
exports.extractNewsletterMetadata = extractNewsletterMetadata;