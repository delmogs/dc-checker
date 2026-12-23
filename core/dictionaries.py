"""Curated themed English word packs + full 370k English dictionary cache."""

import random
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import httpx

from core.config import ENGLISH_ALL_FILE, WORDLISTS_DIR
from core.generators import (
    apply_word_variants,
    load_checked_history,
    validate_username,
)

ENGLISH_ALL_URL = "https://raw.githubusercontent.com/dwyl/english-words/master/words_alpha.txt"

DICT_CATEGORIES: List[Dict[str, str]] = [
    {"id": "niche", "name": "Niche & Literary", "desc": "Rare, aesthetic, and poetic English words"},
    {"id": "goth", "name": "Goth & Dark", "desc": "Nocturnal, macabre, occult, and gothic words"},
    {"id": "com", "name": "Com & Underground", "desc": "Short edgy, moody, and minimalist internet words"},
    {"id": "cyber", "name": "Cyber & Tech", "desc": "Systems, netsec, crypto, kernel, and sci-fi terms"},
    {"id": "myth", "name": "Mythology & Arcane", "desc": "Greek, Norse, Egyptian, and Latin legends"},
    {"id": "nature", "name": "Nature & Celestial", "desc": "Minerals, botanical, terrain, and sky words"},
    {"id": "romaji", "name": "Romaji & Aesthetic", "desc": "Clean Japanese romaji words and short names"},
    {"id": "all", "name": "All English Words (~370k)", "desc": "Full English dictionary (auto-downloaded & cached)"},
]

_PACKS: Dict[str, str] = {
    "niche": """
        aether alabaster alcove alpenglow amber amphora anathema aperture apogee
        arcanum ashen aspen atelier atoll aubade aureole auroral ballast belfry
        beryl bramble brine burnished cadence cairn caldera canticle celadon
        censer cerulean chalice chime chrysalis cinder citadel cloister clove
        cobalt coda corbel covenant cove cupola curfew cypress dapple dawn
        diadem dusk effigy elegy elysian ember epilogue equinox ethereal fable
        fennel finial fjord folio filigree frost frieze gable garnet gilded
        glade glint gossamer halcyon haze hazel heath hemlock hoar horizon
        idyll indigo ivory jasper knoll labyrinth lantern lark laurel lexicon
        lichen lilt liminal linden lintel loch loggia lull lumen luster lyric
        malachite mauve melange meridian mire mistral monolith monsoon moor
        mote murmur myrrh nadir narthex nebula nettle noctule nocturne ochre
        onyx opal oriel pallor parable parapet parchment patina penumbra
        perigee petrichor plume portico prelude prism prologue psalm quartz
        quell quietus rampart redoubt relic reverie rift rime rosette rubric
        sable sanctum sconce selene sepia serenade shale sigil silhouette
        sirocco slate sleet solstice soliloquy sonder sonnet sorrel spire
        squall stanza steeple talisman tallow tansy tarn tarnished tempest
        tenebrous thistle thurible tome topaz turret umber umbra umbrae
        vellum velour verbena verdigris vermilion vesper vesperal vestry
        vignette viridian vortic weir willow wisp yarrow yew zenith zephyr
    """,
    "goth": """
        abyss abyssal acolyte affliction ashen asylum banshee barrow belfry
        blackthorn bleak blight bloodmoon bone bramble burial cadaver cackle
        catacomb cemetery cenotaph charnel cinder coffin corpse corvid coven
        cremate crimson crypt cryptic curse cursed dagger darkness deadfall
        decay demon dirge dismal doom dread dusk eclipse effigy eldritch
        elegy embalm ember entomb epitaph fang feral fiend funeral gallow
        gallows gargoyle gaunt ghast ghastly ghoul gloom gothic grave gravel
        graveyard grim grimoire grisly hallow haunt haunted hearse hemlock
        hex hollow horror ichor impale incant infernal lament lantern leech
        lich macabre malice marrow mausoleum miasma midnight mildew morbid
        morgue mortal moth mourn mourning myrrh necro necropolis nether
        nightfall nightmare nightshade nocturne obelisk obsidian occult omen
        ossuary pall pallid pallor pentagram phantom plague poison poltergeist
        pyre raven reaper relic requiem revenant ritual rot ruin rune sabbath
        sable sacrifice sepulcher sepulchre serpent shade shadow shroud
        sinister skeletal skull somber sorrow specter spectre spell spider
        spire stalker stygian sullen tomb tombstone torment twilight umbra
        undead unholy urn vampire vampiric veil velvet venom vesper void
        voodoo wail waning warlock widow witch wither wraith wrath
    """,
    "com": """
        absent abuse addict afflict agony alias alibi alone altar ambush
        anarchy angel angst anti apathy arson asocial asylum aura awake bane
        banish banishd betray bitter blackout blade blank bleed blind bliss
        blood blur broken brutal burn bury caged calm cancel carnage casket
        chaos choke cipher claw clean clique clone cold coma corrupt crash
        crave creep crime crisis cruel crush cry cult cyber cynic dagger
        damage dark dead deaf death deceit decay defile delirium delude demon
        denial deprave despair detest devil devoid dirt disdain dismay
        dissolve distort dizzy doom dope doubt drain dread dream drift drown
        dull dust dying echo edge ego empty enemy enigma envy erase error
        escape eternal euphoria evade evil exile exist exit expire fade fail
        faint fake fall false fatal fate fault fear feral fever filth final
        flaw flee flesh flicker fog forbid force forget forsake foul fracture
        fragile fraud freak freeze frenzy fright frost fume fury gash gasp
        gaze ghost glare glass glitch gloom gnaw godless gore grave greed
        grief grim grime grind grip grit grudge guilt gutter habit hack
        hades hallow halt harm harsh hate haunt havoc haze heavy hell hex
        hide hollow hostile hound howl husk hype hypno iced icon idle idol
        ignite illusion impure incise infect inferno inflict inject insane
        insomnia intact intent isolate jaded jail jealous jinx jolt judge
        karma keen knife knot lack lash leak lethal liar lifeless limit
        linger loathe lock lone lonely loop lose loser loss lost lucid lull
        lure lurk lust lying madness maim malice malign mania manic mask
        menace mental mercy mess mirage misery mock morose mortal moth mourn
        murk murky mute myth naive nasty nausea negate neglect nerve never
        night nihil noise none nothing nowhere null numb oath obey oblivion
        obscure obsess odium offend omen opaque opium oppose orphan outcast
        pain pale panic paradox paranoia parasite pariah pathetic perish
        perverse pest petty phantom phase phobia pierce pity plague plea
        plight plunge poison pose poser possess pray prey pride primal
        prison probe profane prone proxy psyche psycho pulse punish punk
        pure purge putrid quell quiet rabid rage raid rancid ransom rare
        rash rave raw razor reap rebel recoil refuse regret reject relapse
        relic remain remorse rend repel repulse resent resign resist restless
        revenge revolt rift rigid riot rip risk rival roam rogue rot rotten
        rough ruin rupture rush rust ruthless sadism sadist saint sane
        savage scab scar scare scorn scrape scratch scream scum seal sear
        secret sect sedate seethe seize selfish sever severe shade shadow
        shady shallow shame shard sharp shatter shed shell shift shiver
        shock shred shriek shroud shudder shun sick sicken sigh silence
        silent sin sinful singe sink sinner siren skeptic skull slack slam
        slander slash slay sleaze slice slick slight slime slip slit sloth
        sludge slump smear smirk smoke smolder smother smug snake snap snare
        snarl sneak sneer snide snitch snub sober solemn solo somber soothe
        sore sorrow soul soulless sour spasm spawn spite split spoil spook
        stain stale stalk stark starve static steal steel stench sterile
        stern stiff stifle stigma still sting stitch stoic stolen stone
        storm strain strand strange stranger strangle stray stress strife
        strike strip strive stun stupor subdue submit subtle suffer sulk
        sullen sunken surge suspect suspend swarm sway swear swerve swindle
        swipe swirl switch sworn symbol symptom synapse sync taboo taint
        tame tangle target tarnish taunt taut tear tease temper tempest
        tempt tense tepid terminal terror tether theft thief thirst thorn
        thrash threat thrill throb throne thrust thug thunder thwart tide
        timid tinge tired token toll tomb torn torpid torrent torture toxic
        toxin trace tragic traitor trance trap trauma treason tremble tremor
        trench trial trick trigger trite trouble truce tyrant uncanny unclear
        undead undo undone unease uneasy unfair unfit unholy unknown unlike
        unlock unmade unmask unreal unrest unruly unsafe unsaid unseen
        unsent unsure untamed untold untrue unveil unwell unwise uproar
        upset urban urge usurp utter vacant vacate vague vain valor vanish
        vanity vapor vault veer veil vein velvet venal veneer venom vent
        verge vermin verse vertex vertigo vessel vestige veto vex viable
        vial vibe vice vicious victim victor vigil vigor vile vilify villain
        vim vinyl violate violent violet viper viral virtual virtue virus
        visage viscera vision visor vista vital vivid vixen vocal vogue
        voice void volatile volley volt vortex vouch vow vulgar vulture
        wail waive wake wallow wane wanton ward warden wary waste watch
        waver weak weary weasel weave weird welt whet whim whine whip whirl
        whisper wicked widow wield wild wile willow wilt wily wince wind
        winter wiry wisp wispy witch wither witty wizard woe woeful wolf
        womb wonder worn worry worse worst wound wraith wrangle wrath wreak
        wreck wrench wrest wretch wring writhe wrong wrought wry zeal zealot
        zenith zephyr zero zest zombie
    """,
    "cyber": """
        ack aes airgap algol alias alloc amd64 amqp ansible api apogee argon2
        arm64 arp array asic async atomic auth auto azimuth bash baud bcrypt
        beacon binary bitmask blake3 block boot botnet bpf bridge brotli
        btrfs buffer build byte cache canary cargo cert cgroup chacha chroot
        cipher clang client cli clock clone cloud cluster codec coldboot
        compile compute config console container core cortex cron crypto
        ctags cuda curl cyber daemon data dbuf debug decode decrypt delta
        dentry deploy devops dhcp diff digest dns docker doh dot driver
        dtrace dwarf ebpf ecdsa edge elf encode encrypt endpoint entropy
        enum env eof epoll epoch erlang ether event exec exploit ext4 fetch
        fiber fifo file filter fin firmware flag flash float flow flux fork
        format fpga frame fsck futex fuzz fuzzer gateway gcc gdb git github
        glitch glibc glob gnu golang gpg gpu graph grep grpc hash heap hertz
        hex hkdf hmac host honeypot http2 http3 hypervisor i2p icmp idle
        index init inline inode input int32 int64 intel ion ipc ipv4 ipv6
        irq iso jitter journal json jwt kafka kernel keygen kprobe kqueue
        kube lambda laser latency lexer libc libcurl libuv link linux lisp
        lldb llvm load local lock log login loop ltrace lua lvm macro malloc
        map matrix memfd memory merkle mesh meta metric mips mirror mmap
        mock mode modem module monitor mount mqtt mtu mutex mypyc nan nasm
        nat nebula netcat netdev netns netsec neural neutron nexus nibble
        nil ninja nix nmap node nonce nop null nvme oauth object octet
        offset onion opcode openbsd openssl optix oracle origin ospf ossl
        output overlay packet page parse parsec patch path paxos payload
        pcie peer perf perl pgp phase photon pid pipe pixel pkg plasma
        plugin pointer poll port posix power pragma prefix printf proc
        profile proto proxy ptrace pulsar pulse python qdisc qemu qubit
        quasar query queue quic radix raft raid ramdom random range raw
        react reboot recv redis regex relay render repo reset resolve rest
        retry rev reverse riscv root rootkit route router rpc rsa rst
        runtime rust rustc sandbox sata scala scan schema scope script
        scrypt sdk seccomp secret sector seed segment select semver send
        sensor seq serial server session sha256 sha512 shard shell shift
        shim signal simd sink sip slice slot smb smtp snap snmp socket
        socks5 solid sort source sparc spark spawn spec splice split sql
        sqlite squashfs ssh ssl stack stage state static stats stdlib
        stderr stdin stdout step strace stream stride string struct stub
        subnet sudo super surge swap swift switch sym symlink syn synapse
        sync synth syscall sysctl sysfs systemd table tachyon tag tail
        target task tcp tcpdump telemetry telnet temp tensor term terminal
        test text thread throttle thunk tick timer tls tmpfs token toml
        tool tor trace track trap tree trie trigger trim tty tunnel tuple
        turbo type udev udp uefi uint ulid unix unlink unmap unpack unsafe
        update upgrade uprobe uptime uri url usb user utf8 util uuid uvloop
        valgrind value var vector venv verify version vertex veth vfs video
        view vim virtual vlan vmalloc vnode void volt volume vpn vram vtable
        vulkan wait wake wasm watch watt wayland web webhook webgl webrtc
        wget wheel whois wifi wire wireguard worker wrap write x25519 x86
        xenon xml xor yaml yield zalloc zenith zero zig zip zlib zstd
    """,
    "myth": """
        aegis aether anubis apollo arachne ares argos artemis asgard astraea
        athena atlas atropos aurora avalon azazel baal baldr basilisk
        behemoth bellona boreas cadmus calypso cassandra centaur cerberus
        chaos charon charybdis chimera chronos circe clotho cocytus cronus
        cyclops daedalus daphne deimos demeter diana dionysus dryad echidna
        echo elysium eos erebus eris eros europa eurydice fafnir fenrir
        flora fortuna freya freyr frigg gaia ganymede gorgon griffin hades
        harpy hecate hector helena helios hephaestus hera heracles hermes
        hesperus hestia horus hydra hyperion hypnos icarus idunn inanna
        iris isis janus juno jupiter kali kerberos khepri khonsu kraken
        kronos lachesis lethe leviathan lilith loki luna lycan maenad
        manticore mars medea medusa mercury metis midas midgard minerva
        minos minotaur mnemosyne moirae morpheus muse naiad narcissus
        nemesis neptune nereid nike niobe norn nyx odin odysseus olympus
        ophion oracle orcus orion orpheus osiris pallas pan pandora pegasus
        persephone perseus phobos phoenix pluto poseidon priam prometheus
        proserpina psyche pythia ragnarok rhea saturn satyr scylla sekhmet
        selene seraph seth sibyl sigurd siren sisyphus skadi sobek sol
        sphinx styx surtur sylph tartarus tethys thanatos theia themis
        theseus thetis thor thoth tiamat titan triton tyche typhon tyr
        ulysses uranus valhalla valkyrie venus vesper vesta vulcan wyvern
        ymir zephyrus zeus
    """,
    "nature": """
        acacia agate alder alpenglow amber amethyst anemone aphelion arbor
        arctic ash aspen aster astral atoll aurora autumn avalanche azalea
        azure basalt bayou beryl birch blizzard bloom blossom boulder
        bramble breeze briar brine brook cairn caldera camellia canopy
        canyon cascade cavern cedar celestial chasm cinder cirrus citrine
        cliff cloud clover cobalt comet conifer coral corona cosmos cove
        crag crater creek crest crocus crystal cumulus current cyclone
        cypress dahlia dawn delta desert dew dewdrop diorite drift drizzle
        drought dune dusk earth eclipse eddy elder elm ember emerald
        equinox estuary ether evergreen falcon fauna feldspar fern firth
        fjord flint flora flurry fog foliage forest fossil frost fungi gale
        garnet geyser glacier glade glen gorge granite grotto grove gulf
        hail halcyon harbor hawthorn hazel heath heather hemlock horizon
        hurricane iceberg icicle indigo inlet iris island isle ivy jade
        jasper juniper kelp kestrel knoll lagoon lake larch lark laurel
        lava lavender leaf lichen lilac lily linden loch lotus lunar lupine
        lynx magma magnolia malachite mangrove maple marble marsh meadow
        mesa meteor mica midnight mineral mirage mist mistral monsoon moon
        moonbeam moor moraine moss mountain mulberry myrtle nebula nectar
        nettle nimbus north nova oak oasis obsidian ocean ochre olive onyx
        opal orbit orchid osprey otter owl ozone peak pearl pebble pelican
        peninsula peony peridot permafrost petal petrichor pine pinnacle
        plain planet plateau plover pollen pond poplar poppy prairie
        primrose pumice pyrite quagmire quartz quasar rain rainbow rapids
        ravine reef ridge rift rill rime river rivulet robin rock root rose
        rowan ruby rush sable sage sand sapphire savanna scree sea seagrass
        sequoia shale shoal shore sierra silica silt silver sirocco sky
        slate sleet slope snow snowfall soil solar solstice sorrel sound
        sparrow spring spruce squall star starlight steppe stone storm
        strait strata stratus stream summit sun sunbeam sundown sunrise
        sunset surf swamp swirl sycamore taiga talus tamarack tarn tempest
        terrace thicket thistle thorn thrush thunder thyme tide timber
        topaz torrent trillium tundra turquoise twilight typhoon umber
        umbra upland vale valley vapor veldt verbena verdant vernal violet
        volcano vortex waterfall watershed wave weather weir wetland
        whirlpool wildflower willow wind winter wisp wisteria wren yarrow
        yew zenith zephyr
    """,
    "romaji": """
        akari akuma amaterasu ame aoba aoi arashi asahi asuka ayame byakko
        chibi chiyo daichi daiki fubuki fuji fuyu genji ginga haiku hana
        hanabi haru haruka hayate hibiki hikari hinata hiro homura hoshi
        hotaru ichigo inazuma iroha izumi kaede kage kaguya kai kaizen kami
        kanade kaoru kasumi katana kaze keiko kenji kibo kiri kirin kitsune
        kiyomi kohaku koi kokoro komorebi konoha kotori kumo kuro kuroi
        kuroyuki kyoto mahou makoto masaki matsuri mayumi megumi midori
        mikoto minato mirai misaki mitsuki miyabi mizu mizuki momiji momo
        mori mugen murasaki nagi nagisa nami nanami natsu natsuki neko
        ningen noboru nozomi okami oni orochi raiden raijin rei reina ren
        riku rin ronin ryu ryuji sakura samurai satsuki sayuri seira seiya
        senpai setsuna shigure shika shiki shinigami shinobi shiori shiro
        shizuka shogun sora subaru suisei sumire suzaku suzume tachibana
        taiga taiyo takashi takeda takumi tamashi tanuki tatsuya tenchi
        tengu tenshi toki tomoe torii tsubaki tsubasa tsuki tsukiyo tsunami
        umeko usagi utopia wakaba yami yamato yasuo yokai yoko yoru yoshi
        yoshino yugure yui yuki yukiko yukina yume yumi yuna yuri yuu yuuki
        yuuto zangetsu zen
    """,
}

_FULL_DICT_MEMORY: Optional[List[str]] = None


def get_category_meta(category_id: str) -> Optional[Dict[str, str]]:
    for cat in DICT_CATEGORIES:
        if cat["id"] == category_id:
            return cat
    return None


def is_full_dict_cached() -> bool:
    return ENGLISH_ALL_FILE.is_file() and ENGLISH_ALL_FILE.stat().st_size > 1_000_000


def ensure_full_english_dict() -> Tuple[bool, str, int]:
    """Download and cache ~370k alpha English words locally (git-ignored)."""
    global _FULL_DICT_MEMORY
    WORDLISTS_DIR.mkdir(parents=True, exist_ok=True)
    if is_full_dict_cached():
        words = _read_full_dict()
        return True, "cached locally", len(words)

    try:
        with httpx.Client(timeout=30.0, follow_redirects=True) as client:
            resp = client.get(ENGLISH_ALL_URL)
            if resp.status_code == 200 and len(resp.text) > 1_000_000:
                tmp = ENGLISH_ALL_FILE.with_suffix(".tmp")
                tmp.write_text(resp.text, encoding="utf-8")
                tmp.replace(ENGLISH_ALL_FILE)
                _FULL_DICT_MEMORY = None
                words = _read_full_dict()
                return True, "downloaded 370k English dictionary", len(words)
    except Exception as exc:
        err_msg = str(exc)
    else:
        err_msg = "unexpected download response"

    for sys_dict in (Path("/usr/share/dict/words"), Path("/usr/share/dict/american-english")):
        if sys_dict.is_file():
            raw = sys_dict.read_text(encoding="utf-8", errors="ignore")
            cleaned = [
                w.strip().lower()
                for w in raw.splitlines()
                if w.strip().isalpha() and 2 <= len(w.strip()) <= 32
            ]
            if len(cleaned) >= 10000:
                ENGLISH_ALL_FILE.write_text("\n".join(sorted(set(cleaned))) + "\n", encoding="utf-8")
                _FULL_DICT_MEMORY = None
                words = _read_full_dict()
                return True, f"loaded system dictionary ({sys_dict})", len(words)

    return False, f"failed to download English dictionary: {err_msg}", 0


def _read_full_dict() -> List[str]:
    global _FULL_DICT_MEMORY
    if _FULL_DICT_MEMORY is not None:
        return _FULL_DICT_MEMORY
    if not ENGLISH_ALL_FILE.is_file():
        return []
    words: List[str] = []
    for line in ENGLISH_ALL_FILE.read_text(encoding="utf-8", errors="ignore").splitlines():
        w = line.strip().lower()
        if 2 <= len(w) <= 32 and w.isalpha() and "discord" not in w:
            words.append(w)
    _FULL_DICT_MEMORY = words
    return words


def get_base_words(category_id: str) -> Tuple[List[str], str]:
    cat = category_id.strip().lower()
    if cat == "all":
        ok, msg, _ = ensure_full_english_dict()
        if not ok:
            return [], msg
        return _read_full_dict(), ""
    if cat not in _PACKS:
        return [], f"unknown dictionary category: {category_id}"
    seen = set()
    out: List[str] = []
    for token in _PACKS[cat].split():
        ok, clean, _ = validate_username(token)
        if ok and clean not in seen:
            seen.add(clean)
            out.append(clean)
    return out, ""


def get_dictionary_stats() -> List[Dict[str, object]]:
    rows: List[Dict[str, object]] = []
    for cat in DICT_CATEGORIES:
        cid = cat["id"]
        if cid == "all":
            cached = is_full_dict_cached()
            cnt = len(_read_full_dict()) if cached else 370105
            rows.append({**cat, "count": cnt, "cached": cached})
        else:
            words, _ = get_base_words(cid)
            rows.append({**cat, "count": len(words), "cached": True})
    return rows


def get_dictionary_candidates(
    category_id: str,
    count: int,
    min_len: int = 2,
    max_len: int = 32,
    variant_mode: str = "exact",
    shuffle: bool = True,
) -> Tuple[List[str], int, int, str, str]:
    """Return (candidates, total_pool, remaining_unchecked, profile_key, error)."""
    base, err = get_base_words(category_id)
    if err:
        return [], 0, 0, "", err

    lo = max(2, min(min_len, 32))
    hi = max(lo, min(max_len, 32))
    filtered = [w for w in base if lo <= len(w) <= hi]
    if not filtered:
        return [], 0, 0, "", f"no words in {category_id} matching length {lo}-{hi}"

    pool = apply_word_variants(filtered, variant_mode)
    var_slug = "" if variant_mode == "exact" else f"_{variant_mode}"
    profile_key = f"dict_{category_id}{var_slug}"
    already = load_checked_history(profile_key)
    remaining = [u for u in pool if u not in already]
    if not remaining:
        return [], len(pool), 0, profile_key, ""

    if shuffle:
        random.shuffle(remaining)
    pick = remaining[: max(1, count)]
    return pick, len(pool), len(remaining), profile_key, ""
