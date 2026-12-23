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


BURNED_EXACT_WORDS = {
    "abyss", "acid", "admin", "aether", "alone", "alpha", "amber", "angel", "angst",
    "anime", "anubis", "apollo", "apple", "arctic", "ares", "artemis", "ash", "ashen",
    "aspen", "asylum", "athena", "atlas", "aura", "aurora", "autumn", "avalon", "azure",
    "bane", "bash", "berry", "black", "blade", "blank", "bleed", "blind", "bliss",
    "blood", "bloom", "blue", "blur", "bone", "boot", "broken", "burn", "byte", "cache",
    "calm", "chaos", "cipher", "claw", "clean", "cloud", "cobalt", "code", "coffin",
    "cold", "coma", "comet", "coral", "core", "corpse", "cosmos", "coven", "crash",
    "creep", "crimson", "crypt", "crystal", "cult", "curse", "cursed", "cyber", "daemon",
    "dagger", "dark", "darkness", "data", "dawn", "dead", "death", "decay", "delta",
    "demon", "desert", "despair", "devil", "dirge", "doom", "dread", "dream", "drift",
    "drown", "dusk", "dust", "echo", "eclipse", "edge", "ego", "ember", "empty", "enemy",
    "enigma", "entropy", "envy", "epoch", "error", "escape", "ether", "evil", "exile",
    "exit", "fade", "faint", "fake", "fall", "false", "fang", "fatal", "fate", "fault",
    "fear", "feral", "fever", "fiend", "final", "fire", "flame", "flash", "flaw", "flesh",
    "flux", "fog", "forest", "fork", "fossil", "freak", "freeze", "freya", "frost",
    "fury", "gaia", "gale", "garnet", "gaze", "ghost", "ghoul", "glacier", "glade",
    "glare", "glass", "glitch", "gloom", "gold", "gore", "goth", "gothic", "grave",
    "greed", "green", "grief", "grim", "grime", "grin", "grip", "grit", "grove", "guilt",
    "hack", "hades", "hail", "hallow", "halo", "hana", "harbor", "harm", "haru", "hash",
    "hate", "haunt", "haunted", "havoc", "hazel", "haze", "heart", "heavy", "hell",
    "helios", "hemlock", "hera", "hermes", "hex", "hide", "hikari", "hollow", "horizon",
    "horror", "hoshi", "hound", "howl", "hydra", "hype", "ice", "iced", "icon", "idle",
    "idol", "ignite", "indigo", "inferno", "insane", "iris", "iron", "isis", "ivory",
    "jade", "jaded", "jail", "jasper", "jinx", "jolt", "judge", "juno", "kage", "kai",
    "kali", "kami", "karma", "katana", "kaze", "keen", "kernel", "king", "kiri", "kitsune",
    "knife", "knot", "koi", "kraken", "kuro", "kyoto", "lambda", "lantern", "laser",
    "lava", "leaf", "leak", "lethal", "liar", "lich", "life", "light", "lilac", "lilith",
    "lily", "limit", "link", "linux", "loki", "lone", "lonely", "loop", "lord", "lose",
    "loser", "loss", "lost", "lotus", "love", "lucid", "lull", "luna", "lunar", "lure",
    "lurk", "lust", "lynx", "lyric", "madness", "magic", "magma", "malice", "mania",
    "manic", "maple", "marble", "mars", "mask", "matrix", "mauve", "meadow", "medusa",
    "menace", "mental", "mercury", "mercy", "mesh", "mess", "meta", "meteor", "midnight",
    "mind", "mirage", "mire", "mirror", "misery", "mist", "mizu", "mock", "momo", "monsoon",
    "moon", "moor", "morbid", "mori", "mortal", "moss", "moth", "mourn", "murk", "muse",
    "mute", "myth", "nadir", "naive", "nami", "natsu", "nebula", "necro", "neko", "nemesis",
    "neon", "nerve", "nether", "nettle", "neural", "never", "nexus", "night", "nihil",
    "nil", "ninja", "nix", "node", "noise", "none", "north", "nova", "null", "numb",
    "nyx", "oak", "oath", "obey", "obsidian", "occult", "ocean", "ochre", "odin", "olive",
    "omega", "omen", "onion", "onyx", "opal", "opaque", "opium", "oracle", "orbit",
    "orchid", "origin", "orion", "orphan", "osiris", "otter", "outcast", "owl", "packet",
    "pain", "pale", "panda", "pandora", "panic", "paradox", "parasite", "patch", "payload",
    "peak", "pearl", "pegasus", "petal", "phantom", "phase", "phobia", "phobos", "phoenix",
    "photon", "pierce", "pine", "pity", "pixel", "plague", "plain", "planet", "plasma",
    "plea", "pluto", "poison", "poppy", "port", "pose", "poser", "power", "pray", "prey",
    "pride", "primal", "prism", "prison", "probe", "proto", "proxy", "psyche", "psycho",
    "pulsar", "pulse", "punish", "punk", "pure", "purge", "pyre", "python", "quartz",
    "quasar", "quell", "query", "queue", "quiet", "rabid", "rage", "raid", "raiden",
    "rain", "rainbow", "rancid", "random", "ransom", "rare", "rash", "rave", "raven",
    "raw", "razor", "react", "reap", "reaper", "rebel", "red", "redis", "reef", "rei",
    "reject", "relic", "ren", "render", "repo", "requiem", "reset", "resist", "revenge",
    "revolt", "ridge", "rift", "rigid", "riku", "rin", "riot", "rip", "risk", "ritual",
    "rival", "river", "roam", "robin", "rock", "rogue", "ronin", "root", "rose", "rot",
    "rotten", "rough", "ruby", "ruin", "rune", "rush", "rust", "ryu", "sabbath", "sable",
    "sage", "saint", "sakura", "samurai", "sand", "sane", "sapphire", "saturn", "savage",
    "scab", "scar", "scare", "scorn", "scream", "scum", "sea", "seal", "secret", "sect",
    "seed", "selene", "senpai", "seraph", "serpent", "seth", "sever", "severe", "shade",
    "shadow", "shady", "shale", "shame", "shard", "sharp", "shatter", "shell", "shift",
    "shiki", "shinobi", "shiro", "shiver", "shock", "shogun", "shore", "shred", "shriek",
    "shroud", "shun", "sick", "sigil", "sigh", "signal", "silence", "silent", "silt",
    "silver", "sin", "sinful", "sink", "sinner", "siren", "skeletal", "skull", "sky",
    "slack", "slam", "slash", "slate", "slay", "sleet", "slice", "slick", "slime", "slip",
    "slit", "sloth", "sludge", "slump", "smear", "smirk", "smoke", "smug", "snake", "snap",
    "snare", "snarl", "sneak", "sneer", "snitch", "snow", "snub", "sober", "socket", "sol",
    "solar", "solemn", "solid", "solo", "solstice", "somber", "sonnet", "soothe", "sora",
    "sore", "sorrow", "soul", "sound", "sour", "sparrow", "spasm", "spawn", "specter",
    "spectre", "spell", "sphinx", "spider", "spire", "spite", "split", "spoil", "spook",
    "spring", "spruce", "squall", "stack", "stain", "stale", "stalk", "stalker", "star",
    "stark", "starve", "static", "steal", "steel", "step", "sterile", "stern", "stiff",
    "stigma", "still", "sting", "stitch", "stoic", "stolen", "stone", "storm", "strain",
    "strand", "strange", "stray", "stream", "stress", "strife", "strike", "strip", "strive",
    "stun", "styx", "subaru", "subtle", "sudo", "suffer", "sulk", "sullen", "summit", "sun",
    "sunken", "super", "surf", "surge", "swamp", "swarm", "swap", "sway", "swear", "swift",
    "swirl", "switch", "sworn", "sylph", "symbol", "synapse", "sync", "synth", "taboo",
    "taint", "tame", "tangle", "target", "tarn", "taunt", "taut", "tear", "tease", "temp",
    "temper", "tempest", "tempt", "tengu", "tense", "tenshi", "tensor", "tepid", "terminal",
    "terror", "test", "tether", "theft", "thief", "thirst", "thistle", "thor", "thorn",
    "thrash", "thread", "threat", "thrill", "throb", "throne", "thrust", "thug", "thunder",
    "thwart", "thyme", "tide", "timber", "timid", "tinge", "tired", "titan", "token",
    "toll", "tomb", "tome", "topaz", "tor", "torn", "torrent", "torture", "toxic", "toxin",
    "trace", "track", "tragic", "traitor", "trance", "trap", "trauma", "treason", "tree",
    "tremble", "tremor", "trench", "trial", "trick", "trigger", "trite", "triton", "trouble",
    "truce", "tsuki", "tsunami", "tundra", "tunnel", "turbo", "turret", "twilight", "typhoon",
    "tyr", "tyrant", "umber", "umbra", "uncanny", "undead", "undo", "undone", "unease",
    "unfair", "unfit", "unholy", "unix", "unknown", "unlike", "unlock", "unmade", "unmask",
    "unreal", "unrest", "unruly", "unsafe", "unsaid", "unseen", "unsent", "unsure", "untamed",
    "untold", "untrue", "unveil", "unwell", "unwise", "uproar", "upset", "uranus", "urban",
    "urge", "urn", "usagi", "user", "usurp", "utopia", "utter", "vacant", "vacate", "vague",
    "vain", "vale", "valhalla", "valkyrie", "valley", "valor", "vampire", "vanish", "vanity",
    "vapor", "vault", "vector", "veer", "veil", "vein", "velvet", "venal", "veneer", "venom",
    "vent", "venus", "verbena", "verdant", "verge", "vermin", "vernal", "verse", "vertex",
    "vertigo", "vesper", "vessel", "vesta", "vestige", "veto", "vex", "viable", "vial",
    "vibe", "vice", "vicious", "victim", "victor", "video", "view", "vigil", "vigor", "vile",
    "vilify", "villain", "vim", "vinyl", "violate", "violent", "violet", "viper", "viral",
    "virtual", "virtue", "virus", "visage", "vision", "visor", "vista", "vital", "vivid",
    "vixen", "vocal", "vogue", "voice", "void", "volatile", "volcano", "volley", "volt",
    "voodoo", "vortex", "vouch", "vow", "vpn", "vulcan", "vulgar", "vulture", "wail",
    "wait", "waive", "wake", "wallow", "wane", "wanton", "ward", "warden", "warlock", "wary",
    "wasm", "waste", "watch", "water", "watt", "wave", "waver", "weak", "weary", "weasel",
    "weather", "weave", "web", "weird", "welt", "whet", "whim", "whine", "whip", "whirl",
    "whisper", "wicked", "widow", "wield", "wifi", "wild", "wile", "willow", "wilt", "wily",
    "wince", "wind", "winter", "wire", "wiry", "wisp", "wispy", "witch", "wither", "witty",
    "wizard", "woe", "woeful", "wolf", "womb", "wonder", "worker", "worn", "worry", "worse",
    "worst", "wound", "wraith", "wrangle", "wrath", "wreak", "wreck", "wren", "wrench",
    "wrest", "wretch", "wring", "writhe", "wrong", "wrought", "wry", "wyvern", "xenon",
    "xml", "xor", "yami", "yaml", "yarrow", "yew", "yield", "ymir", "yokai", "yoko", "yoru",
    "yoshi", "yui", "yuki", "yume", "yumi", "yuna", "yuri", "yuu", "yuuki", "zeal", "zealot",
    "zen", "zenith", "zephyr", "zero", "zest", "zeus", "zig", "zip", "zombie",
}

_RARE_ADDITIONS: Dict[str, str] = {
    "niche": (
        "abeyance abscissa accismus acedia aculeate adumbrate aegrotat aglet aigrette "
        "alembic algid alluvion aludel amaranthine ambry amice anabasis anacoluthon "
        "anamnesis anfractuous anodyne anomie antinomy aphotic apocrypha aporia apothegm "
        "apricity arbalest architrave argosy arras asyndeton atavism athame aumbry "
        "autochthon avuncular badinage baldachin balefire barcarolle basinet bathos "
        "bdellium bellwether benison bezant bibliopole bivouac blazonry bodkin bombazine "
        "borborygmus bosky bourdon bricolage brocade brummagem bucolic burgeon cabochon "
        "cacoethes caduceus caesura caliginous calumny camlet campanile canard canorous "
        "caparison carcanet carillon caryatid casement catachresis catafalque cathexis "
        "celerity cenobite cerement chalcedony chambray chantry chasuble chiaroscuro "
        "chimerical cinerary cincture claque clerestory clinamen cloisonne colophon "
        "comity compunction concinnity congeries contumely coruscate corybantic crepuscule "
        "cynosure dalliance decussate defenestrate dehisce demiurge denouement desuetude "
        "diaphanous didactic dimity disquisition dithyramb diurnal dolorous dragoman "
        "dulcet ebullient ecdysis eclogue edacious effulgent eidolon elenchus eleemosynary "
        "elision empyrean enallage encomium enervate enjambment ensconce ephemera epiclesis "
        "epithalamion equipoise eremite ersatz eschaton estival etiolate eudaimonia "
        "evanesce exegesis exiguous exordium expostulate exsanguinate extirpate fabliau "
        "farrier fealty febrile feckless fenestration festoon fettle fimbriate flabellum "
        "flambeau fleuron florescence flotsam florilegium foison fontanel forfend "
        "foudroyant frangible fugacious fulgent fuliginous furbelow fustian gabardine "
        "galimatias gallimaufry gambrel gaskin gelid geminate genuflect gewgaw gimcrack "
        "glabrous glair glaucous glebe glissade glossolalia gnomic gonfalon gradine "
        "graticule greaves grimoire grisaille grogram guerdon gules gyre habergeon "
        "halidom hamartia hapax hauberk hebdomadal hebetude helicon hemistich hendiadys "
        "heresiarch heuristic hibernal hidalgos hieratic hierophant hippocrene histrionic "
        "hogshead holophrase homily horologium howdah hoyden hummock hyaline hymeneal "
        "hypallage hyperborean hypnagogic hypostasis iambe ichneumon iconodule ideogram "
        "idioblast ignis iliadic imago imbroglio immure impalpable impavid impecunious "
        "imprimatur inchoate incunabula indite ineffable ineluctable inglenook inkle "
        "insouciant intaglio interstice intransigent invective involucrum irenic isogloss"
    ),
    "goth": (
        "accidia acherontic adytum aegirine alcazar algolagnia anathema ankou apotropaic "
        "arcanist arcosolium aspergillum atramen atrorubent augury aumbry autocephalous "
        "baleful barrowwight basilica belladonna benighted bezique blackletter bloodletting "
        "boggart bonesetter brumous caducous caliginous capuchin carrion catalepsy "
        "cataphract cenotaphic cerberus cerement charnelhouse chthonic cinerary circumambulate "
        "claustral clavis clepsydra coenobite columbarium commination concubine confiteor "
        "consanguine corbeau corbie crepuscular crozier crucifer cryptogram cucullate "
        "culverin cypresses daemoniacal damascene darkling deadlight deasil decumbent "
        "defunct deliquesce demoniac deodand derelict descant desecrate diablerie "
        "diabolist diesirae dimness dirgeful disinter dismals disquietude dolmen "
        "doppelganger dourness draugr dree drossiness dryasdust dungeoness duskiness "
        "ebonize ectoplasm effluvium eidolon eldritchly elegiacal embalmer emaciate "
        "empyema encaustic endlong enshroud entombment epicedium epigrapher erebean "
        "escharotic eschatology excoriate execrate exequies exhumation exorcist exsanguine "
        "falchion fantasmagoria feralness feretory fetidness feverfew filigreed flagellant "
        "flammulated fletching flittermouse forebode forlornness foulness foxfire "
        "freneticism fuligin fulminate funereal furies fuscous galbanum gallowsbird "
        "gamboge gangrenous garrote gauntness gelidity genethliac ghastliness gibbet "
        "glamourist gloominess gnashing goetia goetic gorgoneion gossamered gravedigger "
        "graveness greybeard grimalkin grimness grisliest grotesquerie grue gruesomeness "
        "guillotine gules gyromancy haggardness halberdier hallows hamadryad handfast "
        "harbinger harrowing haruspex hauntings hawkmoth headstone hearselike heartache "
        "hecatomb hellbender hellebore hellhound hempen henchman hereticism hermetist "
        "hexagram hierodule hoarfrost hobgoblin hollowness homunculus horripilation "
        "hospice houndstooth howlermonkey humeral hydropathy hymnal hypogeum"
    ),
    "com": (
        "abjectly abjure abnegate abrade abscond abstruse acerbity acridity acrimony "
        "adverse aesthete affray aghast agnostic alacrity alcazar alienated aloofness "
        "amoralist amuck anachronism anathema anhedonia animus anomie antagonism apathy "
        "apocryphal apostasy apostate apotheosis apparition arcanum ardency artifice "
        "asceticism askance asperity aspersion asseverate astringent ataraxia atavistic "
        "atrophy attenuation audacious augur austere autarky avaricious avulsion "
        "backbiting balefire banefulness barratry bastinado bathos bedlamite beguile "
        "belabor beleaguer bellicose belligerent bemoan benighted bereft besmirch "
        "besotted bestial betoken bewail bewitched biliousness blackguard blague "
        "blanching blaspheme blatancy bleakness blemish blighted blitheness bloodless "
        "bludgeon blusterer bohemianism bombast boorishness brackish braggadocio "
        "brashness bravado brazenness brevity brigandage brimstone broiling brooder "
        "browbeat bruiser brusque brutality buccaneer buffoonery bulwark bungler "
        "burlesque burnish butcherly cabalistic cacophony cadaverous cadge caitiff "
        "calamitous callousness calumniate cankered cantankerous capitulate capricious "
        "captious carouse carping castigate cataclysmic caustic cavil censorious "
        "chagrin charlatan chary chastise chauvinist chicanery chide chimerical "
        "choler choleric churlish circuitous clamorous clandestine clannish clemency "
        "cliquish cloistered cloture clumsy coagulate coalesce coercion cogent "
        "collusion combative complicit compunction conceited conciseness conclave "
        "condescend condone conflagration confound congeal connivance connive "
        "conscript consign conspiracy consternation constrained construe consummate "
        "contagion contemn contentious contiguity contrite contumacy contumely "
        "conundrum convulse copious coquette cordon corrosive corruptible coterie "
        "countermand coup dastardly dauntless deadpan debacle debase debauchery "
        "debilitate decadence decamp decapitate deceitful decimate declaim decrepit"
    ),
    "cyber": (
        "abiword aead afxdp ahci amlogic anacron apparmor archlinux arping asn1 "
        "aslr atexit autofs auxv backhaul backplane backpressure badblocks ballooning "
        "base32 base58 base64 base85 bcache bcachefs binfmt binutils bitfield bitflip "
        "bitrot bitstream bitvec blake2b blake2s blkdev blkio blkmq bmap bochs "
        "bootchart bootloader bootmgr bpftrace brctl bsdlabel btree busybox byobu "
        "bytecode cachyos callgraph capsh cbor ccache cdefs cgroups2 chardev checksum "
        "chrooted cifs cgroupsv2 ckpt clflush clocksource cmpxchg cmsg coalesce "
        "coldstart comptime conntrack coreboot coredump coreutils cpio cpufreq cpuid "
        "cpuset crc32c crng crosscompile cryptsetup cscope csum ctype cubin currying "
        "cutover cwd dcache dconf dentrycache devfs devicetree devlink devmem devpts "
        "devtmpfs dfu dhclient diffstat dmabuf dmcache dmcrypt dmintegrity dmloop "
        "dmraid dmsnap dmthin dmverity dnscrypt dnsmasq dnssec doas dpdk dracut "
        "dmesg drmkms dsdt dtraceable dualboot dumpcap duplicity dwz dyld dynalink "
        "e2fsck earlyoom ebtables eccram ecdh ed25519 ed448 edac edid efibootmgr "
        "efistub efivars elfutils emmc enodev enomem epollwait erofs esxi ethtool "
        "evdev execve exfat ext2 ext3 f2fs fadvise fail2ban fanotify fastboot fat32 "
        "faulty fcntl fdinfo fdpass fdt fiemap filecap filesys fimap findmnt firejail "
        "firecracker flatpak flock fls fmac fnmatch fontconfig forkbomb fpu fscrypt "
        "fsnotify fstab fsverity ftrace fullcone fuse3 futex2 fwupd gdbserver "
        "geninitrd genl getdents getent getopts getrandom getrlimit gic gitignore "
        "gitmodules gitsign glsl glxinfo gmp gnupg gnutls gobject gperf gpgme "
        "gpiochip gprof2dot gptfdisk grsecurity gsettings gstreamer gtk4 gvisor"
    ),
    "myth": (
        "abraxas acheron actaeon admetus adonis adrastus aeacus aeetes aegeus aegir "
        "aegisthus aeneas aeolus aesculapius agamemnon aglaea agrona ahriman ahura "
        "ajax alcestis alcmene alcyone alecto alfheim aloadae althaea amalthea "
        "amaterasu amazons ambrosia amphion amphitrite amun ananke anchises andromache "
        "andromeda angra angurboda anshar antaeus anteros antigone antiope anunnaki "
        "aodh apate apep aphrodite apis apophis apsu aradia aranyani arcadia arethusa "
        "argonauts ariadne arion aristaeus arjuna artio asclepius asherah asmodeus "
        "asphodel astarte asteria asterion astraeus astyanax atalanta ate atreus "
        "attis atum audhumla augeas aulis autolycus auxo aventine avernus azrael "
        "bacchus badb bahamut balor banba barghest bastet bau belenos belial belisama "
        "bellerophon bellona bendis beowulf bergelmir bes bhairava bia bifrost "
        "bilskirnir blodeuwedd boann bodhisattva boggart bor bragi brahma bran "
        "branwen bres briareus brigid briseis brisingamen brontes browny brynhildr "
        "buraq busiris cabiri cacus caduceus caeneus calchas calliope callisto "
        "calydonian camenae camilla camulus canopus capaneus carmenta carpo castalia "
        "castor cecrops celaeno celeus cenarius cepheus cephalus ceridwen cernunnos "
        "ceto ceyx chalciope chaosium charites chiron chloris chrysaor chryseis "
        "chryses chthonius cicones cimber cimmeria cinyras clio clymene clytemnestra "
        "clytie coeus colchis comus concordia consus copreus corcyra core coronis "
        "corybantes cottus cranae cratus creon cretheus creusa crius croesus cronia "
        "ctesiphon cuchulainn cupido curetes cybele cycnus cyllene cymopoleia cyrene"
    ),
    "nature": (
        "abalone absinthe acanthus aconite actinolite adamantine adularia aegirine "
        "agapanthus agaric ageratum ailanthus alabastrine albatross albicore albite "
        "alchemilla alcyonarian aldermanic aleurite alexandrite alfafa alfilaria "
        "alkali alkanet allspice alluvion almandine alstroemeria alumroot alyssum "
        "amaranth amaryllis amazonite amblygonite ambrette amelanchier amethystine "
        "ammonite ampelopsis amphibole amygdaloid anatase anchusa andalusite andesite "
        "andromeda angelica anglesite anhydrite aniseed ankerite annatto anorthite "
        "anorthosite anticlinal antimony apatite apophyllite aquilegia aquamarine "
        "aragonite araucaria arborvitae arbutus arctostaphylos areca arenaceous "
        "argemone argentite argillite argonaut arisaema aristolochia armeria arnica "
        "aroid arrowroot arrowsedge arsenopyrite artemisia arum asafetida asarabacca "
        "asbestiform asclepias ashlar asphodel aspidistra asplenium astilbe astragalus "
        "atacamite athel atriplex aubrietia aucuba augite auricula auriferous "
        "aventurine avens avocet axinite azurite babassu baccharis baddeleyite "
        "bajada baldcypress baldmoney balsamroot bamboo baneberry banksia banyan "
        "baobab barberry barite barkcloth barleycorn barnacle barramundi basaltic "
        "basanite basilisk basswood bastnaesite bathymetry bauxite bayberry bdellium "
        "beakmoss bearberry beargrass beebalm beechwood begonia belemnite bellflower "
        "bellwort benitoite bentonite benzoin berberis bergamot bermudagrass beryllonite "
        "betony betula bignonia bilberry bindweed bioherm biotite birchbark birdseye "
        "birthwort bismuthinite bistort bittersweet bittern blackhaw blackthorn "
        "bladderwort bluestem bluestone bloodroot bloodstone bloodwood bluebell "
        "blueberry bluebonnet bluefish bluegill bluejay bluethroat bogbean bogmoss"
    ),
    "romaji": (
        "abura ageha aikido aishiteru ajisai akane akatsuki akebono akira amagumo "
        "amanojaku amateru amatsukaze amefuri ametsuchi anata anju anko aogumo "
        "aoharu aokigahara aozora arare arigatou asagao asagiri asakusa asanagi "
        "ashikaga ashura atarashii atsumori aware ayakashii ayano azuma bakemono "
        "bakufu banzai benibara benitsubaki biwa bokken bonbori bonsai bushido "
        "byoudou chado chigiri chihaya chikara chikuzen chirimen chise chiyoda "
        "choucho chuuou daibutsu daidai daimyo daisen dango daruma dengaku dororo "
        "doshisha ebisu edokko eien eikou emaki enishi enma enoki ensou erabi "
        "fubukii fudo fugetsu fujin fujisan fujitsubo fukagawa fukurokuju fumiko "
        "funaoka furin furinkazan furoshiki fusuma futaba futari futon fuuga fuujin "
        "fuurin fuusetsu fuyuki gagaku gaiden gaki gakusei gamera garasu geisha "
        "gekka gekkou genbu gendai genkai genki genroku gensou geta gion gohei "
        "gokuraku gomoku gorou gouki guuji gyokuro habaki hachiman hadou hagi "
        "haibara haikara hakama hakodate hakone hakuba hakuchou hakuro hakuryu "
        "hakuun hamaguri hanafuda hanami hanamizuki hanamura hanazono hannya "
        "haori harakiri harinezumi harugasumi harukaze haruno harusame hashi "
        "hasu hatamoto hatsuhi hatsukoi hatsune hatsuyuki hayabusa hayashi hazuki "
        "heian heike hibachi hibari hidamari hideo higashi higan higanbana hiiragi "
        "hikage hikawa hikoboshi himawari himeji himiko hinagiku hinoki hiragana "
        "hirameki hiroki hiromi hiroshi hisagi hisashi hisoka hisui hitachi hitodama "
        "hitomi hitotsu hiyori hojo hokage hokori hokuto homare honmaru honoka "
        "honoo horai hoshikuzu hoshizora hotarubi hotoke houou hyakki hyakuya "
        "hyouga ibara ibuki ichiban ichika ichimatsu ichirin ichiro idaten igarashi"
    ),
}


def get_base_words(category_id: str) -> Tuple[List[str], str]:
    cat = category_id.strip().lower()
    if cat == "all":
        ok, msg, _ = ensure_full_english_dict()
        if not ok:
            return [], msg
        return _read_full_dict(), ""
    if cat not in _PACKS:
        return [], f"unknown dictionary category: {category_id}"
    raw_text = _PACKS[cat] + " " + _RARE_ADDITIONS.get(cat, "")
    seen = set()
    out: List[str] = []
    for token in raw_text.split():
        ok, clean, _ = validate_username(token)
        if ok and clean not in seen:
            seen.add(clean)
            out.append(clean)
    return out, ""


def get_dictionary_stats(skip_burned: bool = True) -> List[Dict[str, object]]:
    from core.cache import get_blocked_set
    blocked = get_blocked_set(include_taken=True, include_available=True)
    if skip_burned:
        blocked = blocked | BURNED_EXACT_WORDS
    rows: List[Dict[str, object]] = []
    for cat in DICT_CATEGORIES:
        cid = cat["id"]
        if cid == "all":
            cached = is_full_dict_cached()
            if cached:
                words = _read_full_dict()
                cnt = len(words)
                rem = sum(1 for w in words if w not in blocked)
            else:
                cnt = 370105
                rem = 370105
            rows.append({**cat, "count": cnt, "remaining": rem, "cached": cached})
        else:
            words, _ = get_base_words(cid)
            rem = sum(1 for w in words if w not in blocked)
            rows.append({**cat, "count": len(words), "remaining": rem, "cached": True})
    return rows


def estimate_dictionary_pool(
    category_id: str,
    min_len: int = 2,
    max_len: int = 32,
    variant_mode: str = "exact",
    ignore_taken: bool = False,
    skip_burned: bool = True,
) -> Tuple[int, int, str]:
    '''Return (total_pool, remaining_unchecked, error) without materializing huge variant lists.'''
    from core.cache import get_blocked_set
    base, err = get_base_words(category_id)
    if err:
        return 0, 0, err

    lo = max(2, min(min_len, 32))
    hi = max(lo, min(max_len, 32))
    filtered = [w for w in base if lo <= len(w) <= hi]
    if not filtered:
        return 0, 0, f"no words in {category_id} matching length {lo}-{hi}"

    blocked = get_blocked_set(include_taken=not ignore_taken, include_available=True)
    if skip_burned and variant_mode == "exact":
        blocked = blocked | BURNED_EXACT_WORDS

    if variant_mode == "exact":
        total = len(filtered)
        rem = sum(1 for w in filtered if w not in blocked)
        return total, rem, ""
    if variant_mode == "suffix_underscore":
        valid = [f"{w}_" for w in filtered if len(w) < 32]
        return len(valid), sum(1 for u in valid if u not in blocked), ""
    if variant_mode == "prefix_underscore":
        valid = [f"_{w}" for w in filtered if len(w) < 32]
        return len(valid), sum(1 for u in valid if u not in blocked), ""
    if variant_mode == "suffix_dot":
        valid = [f"{w}." for w in filtered if len(w) < 32]
        return len(valid), sum(1 for u in valid if u not in blocked), ""
    if variant_mode == "clean_mix":
        total = 0
        rem = 0
        for w in filtered:
            total += 1
            if w not in blocked:
                rem += 1
            if len(w) < 32:
                for cand in (f"{w}_", f"_{w}", f"{w}."):
                    total += 1
                    if cand not in blocked:
                        rem += 1
        return total, rem, ""

    pool = apply_word_variants(filtered, variant_mode)
    return len(pool), sum(1 for u in pool if u not in blocked), ""


def get_dictionary_candidates(
    category_id: str,
    count: int,
    min_len: int = 2,
    max_len: int = 32,
    variant_mode: str = "exact",
    shuffle: bool = True,
    ignore_taken: bool = False,
    skip_burned: bool = True,
    check_all: bool = False,
) -> Tuple[List[str], int, int, str, str]:
    from core.cache import get_blocked_set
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
    blocked = get_blocked_set(include_taken=not ignore_taken, include_available=True)
    if skip_burned and variant_mode == "exact":
        blocked = blocked | BURNED_EXACT_WORDS
    remaining = [u for u in pool if u not in blocked]
    if not remaining:
        return [], len(pool), 0, profile_key, ""

    if shuffle:
        random.shuffle(remaining)
    if check_all or count <= 0:
        return remaining, len(pool), len(remaining), profile_key, ""
    pick = remaining[: max(1, count)]
    return pick, len(pool), len(remaining), profile_key, ""
