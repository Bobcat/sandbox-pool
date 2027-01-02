"""Verify pinned runtime assets and prepare OCI bundles for sandbox jobs."""

import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import stat
import tarfile

from ..profiles import GUEST


RUNTIME_HASHES = {
    "runsc": "dd4eb307fa9af2954ab8995fdbbfaa52b598b226f5ab30b2bcf33eaa37df58a2",
    "containerd-shim-runsc-v1": "e23567f7629a4fc29522bf7f3ba409f2ea975bbf18458af5c3f6fa6cdfebd6eb",
    "gvisor-bin/checkpointgofer": "c58ec98f1a5a9f553944e1ebe0343b0c0072c8ba3bf710488c4815fff2b95712",
    "gvisor-bin/gvisor-proc-umounter": "b3bbbaef5ddc62084e5febd19d3acca14f3d42b2a25d8552fb40def699467019",
    "gvisor-bin/gvisor_sentry": "68c68456240ae23d8a1ed8cfc38c2036974beab4ad72ee379000c6f0f60ce467",
    "gvisor-bin/gvisor-sentry-prewarmer": "f042cd65806680fd109d18d588c52a97c4f56eb4270d3b2033dce74e6049e672",
    "gvisor-bin/runsc-fd-parking": "03af90d07ea466c10ecc3e3ba839b2a59540959dd3286aea3886917cba850c11",
    "gvisor-bin/runsc-metric-server": "bc7fa9a2340c2727253830dcfbac8443dd91d0dfb900ba856c4b0ddf6eccf532",
    "gvisor-bin/runsc-netgofer": "6c6c315a300d6b0f45ea6878dfc99792d9bb7e90c9d48f4fedc28118f2773211",
}
IMAGE_HASHES = {
    "lib/x86_64-linux-gnu/libc.so.6": "097407f53c91508039447fce0de01efeb60360abaa6508a47ec9023ff1d63514",
    "lib/x86_64-linux-gnu/libexpat.so.1": "6bdc76c89ac6c39e0592f6597bc47413449ebedf9b66d05398b1e0855ab6f0ee",
    "lib/x86_64-linux-gnu/libm.so.6": "9f251faba7797b5ff70da47a84169d1d1d3f31516660f55cf301bb5647222416",
    "lib/x86_64-linux-gnu/libz.so.1": "f61677c7bdb7c2aa2a243ea781bfd16afcb361cede7b4ef76127a9d8eb9a5242",
    "lib64/ld-linux-x86-64.so.2": "bc3a160bc03c5b3d03f8eefada00cc99cb9dee5b0c1057565551b667e087df64",
    "usr/bin/python3.12": "6aadb2fdb67d93edade833a074619e6be6b060d25ef47b0cebb6f0aa952bd410",
    "usr/lib/python3.12/encodings/__init__.py": "78c4744d407690f321565488710b5aaf6486b5afa8d185637aa1e7633ab59cd8",
    "usr/lib/python3.12/encodings/aliases.py": "6fdcc49ba23a0203ae6cf28e608f8e6297d7c4d77d52e651db3cb49b9564c6d2",
    "usr/lib/python3.12/encodings/ascii.py": "578aa1173f7cc60dad2895071287fe6182bd14787b3fbf47a6c7983dfe3675e3",
    "usr/lib/python3.12/encodings/utf_8.py": "ba0cac060269583523ca9506473a755203037c57d466a11aa89a30a5f6756f3d",
    "usr/lib/python3.12/os.py": "316d1b7307fd851bded3423c9d437e0a383c725d993f0fcff2e8b749fe560b62",
}
BASH_IMAGE_HASHES = {
    "usr/bin/bash": "bc5945feb8bd26203ebfafea5ce1878bb2e32cb8fb50ab7ae395cfb1e1aaaef1",
    "usr/bin/[": "f62341fe6df02bd8fc8ff6bfa8784ec7a6d6101f40ac9a248485f04f92857f47",
    "usr/bin/arch": "1cb014b56ad2c53115948771876e299cd85c4e79d38323ba70fd2f10ae82882c",
    "usr/bin/awk": "9150b42e78b22231bd83131e1db2530a7a7fa0677e189ac7c5cc1520c42c9e88",
    "usr/bin/b2sum": "c931b9dde7223cd4a456924c7ef1e47dfc0ae3a5560d386620a048acc1c93129",
    "usr/bin/base32": "4e666ee8aebb1b80152bf88c1b2c2d19ff6b7c05472d20ea40638401d2434e99",
    "usr/bin/base64": "6ea972c8cb3fe829c13a030c2b4f4a5194f792d7305b19005197d085aad5001f",
    "usr/bin/basename": "fc455c57afe3afb1772c097c6be408725ece261be9182840a490bbe1545992c8",
    "usr/bin/basenc": "cefd4652f1ee79a6de966cfd55bd6429a013e08ed16e341f4adf15d0b5d8b566",
    "usr/bin/cat": "0d5c6788b9e87eb2f6672ae7dd1fb1fc9e4d13b930d988f28e4c040ff5b79c19",
    "usr/bin/chcon": "c0823496199a9ab841666ca7495703c7d8a8e544618b96f79cc704494530af57",
    "usr/bin/chgrp": "bae78060ffb0c3f9e754f37a238f9de58c2fdcf6eb88239b9ea2ed947bfb5108",
    "usr/bin/chmod": "636dc2e0792244a537121ec10b6e140797cb8d27d231f5c1d025148d1b0c6fc8",
    "usr/bin/chown": "8015daf73cb05bbfd746a7409407ede80f06d9cadd655b14776d437913152576",
    "usr/bin/cksum": "9e459ded435417fdc42cdf6657aea96524580db3acc3eae8cfc522e93eb4c725",
    "usr/bin/cmp": "b4589abb5222ad6aa4ef63ac31006766f99d1b82cdee30316349f3ad37b80189",
    "usr/bin/comm": "b7d01216432beb6b35012fc884c7d5c52c85a4ad7798d5aa000fb01a80b67e7b",
    "usr/bin/cp": "95cdd604fdf0a292e349d27d1a80170ca0913bd3bbd9d2c0fcfc6c8adaebe2f0",
    "usr/bin/csplit": "4e8e75e25ef5560bec12a18f12df4f55e9bfbbebc571e60d77f98cc79b22c937",
    "usr/bin/cut": "74e458a2da3a338c2b9e9a9180c300ed344f214d5f9de79dc39f7fa050d9c476",
    "usr/bin/date": "7d870c845fe650dffb1f55f3db9233a1815213de3f4d1db5d0c2af06c2d22752",
    "usr/bin/dd": "12ad2eac319076241332f01205749b7a2ede42c07a95ea0f789cbcc31cf60512",
    "usr/bin/df": "83dbe7428a5c042b6199c2ee147684fa578b71e9fd4b83e7d1bdb03b9510bba8",
    "usr/bin/diff": "0c153b6b0a4270d47b0282651202c2fe34d6d8895f478aa383c34a8867c26b04",
    "usr/bin/dir": "79e9abafeb91dab77e908620d15f63dbb58d221b8c868bd2046a62933797b297",
    "usr/bin/dircolors": "c7d08b565cfdbb2f74894f614ad6c47fe12bcd5783708f6c48b2f6651761938b",
    "usr/bin/dirname": "0c6767fd8f78935fef72524709bf57e147498a077eaf47ad29eacf8f8e8d4413",
    "usr/bin/du": "872ef616defa9ecfc93c50a8da5d6144b4dfc93378882ad82198369433bd16c1",
    "usr/bin/echo": "5c63567e30e1e9c99aabecc1b87a3780b3c134e3854de88c4ed48bedab736bf7",
    "usr/bin/env": "886e5fa8be716b03eeda48856e0f04493f2969fc148fb7812594ffac647fa050",
    "usr/bin/expand": "df539a6c8843440e50875019bf269a25d36be2518a4ee8da693c55028a21bb83",
    "usr/bin/expr": "4e159963030de45b4ebada281b17f819fc07e210998a7f67aeb85dc89caec356",
    "usr/bin/factor": "c87caacbd2a40fb4e16398e8cf1d7aceca214af64b09e9635ebdbb449898478b",
    "usr/bin/false": "e51fc98d1215569a555c03c991835c234d6f05ded01a23ae99a33b8854270e86",
    "usr/bin/find": "ac1ea1c5391de921aca1572f1bf25d03707beb3887b27c16a5b4948fd553941b",
    "usr/bin/fmt": "215c0332273edfd7c448ff049a01c4fbfe2530563f9aab6c6557834607df447d",
    "usr/bin/fold": "d196b816df8bf67282fd7095261b31882c65be4b5fa0fc62dc2dc6b4ebdfddf0",
    "usr/bin/grep": "20a35a4c18f2fe9e6305c1cbf866b9c0fcc3f957132ae66028c99ec353bb0a80",
    "usr/bin/groups": "09f588df72a6442e6d8effa8342828a74c637dd3df8dacba049282a301e73627",
    "usr/bin/head": "2f990e7472d0c4dc6826c4afd827c61288d8a7f5e12debe8b116a99eeab7b83e",
    "usr/bin/hostid": "72ee0a8faed4f09955f72c5029ed9e01e338361c8e44b6348e0e536071cbe311",
    "usr/bin/id": "0e967a87e22a60b330c6dbdc7affe1dda41f342f14d20877725f0486d8777df2",
    "usr/bin/install": "14e9088c53f771fea828d81866a22c7817177504d1f993a1f5ed2f70373ebe17",
    "usr/bin/join": "b4b2b25ae04bcebd4a7a3b39be93abd9d2f2b2a92db7e9c8e9c6dc71db5a387d",
    "usr/bin/jq": "eee6f2ae7194cf9ea6d8fbfb7132a1556bb54ed19b21f89e2f1de8a2452eec85",
    "usr/bin/link": "174d4bc47bb152ed8ae0f10398488ccd9293660e70bf677323061cbf93b63722",
    "usr/bin/ln": "059a363e62adcc10e14e55b5c82df6945509303eb32370b02c461311329ad261",
    "usr/bin/logname": "7d32359bb5f93b744cb69178e0adefb606c48a2204c494d8bcdd85544db96e34",
    "usr/bin/ls": "2726eb35864608ff34969fbf45ef4afcbba95eefed5ce5653c9c0124c4cd26cf",
    "usr/bin/md5sum": "21968db5562ce701ba4a652264118949f325eaa2beea252111543b301bda24bf",
    "usr/bin/mkdir": "430c3f949d7d328cd835722f5bbddeac0956fbdfbbb6a197e0abb1def3ed27e2",
    "usr/bin/mkfifo": "67062cf99f0db6803e59da5758b9adc167e3828140b8ea5b1832d12118ac8e44",
    "usr/bin/mknod": "b87e4d0c319dacd0bf1efe4937a2f75a7f4ca2332400a0d714581a46053d0782",
    "usr/bin/mktemp": "7e4b5260cd8eebb68c28c66dd279394aee9139ff6e3b7023d21c875821bc3110",
    "usr/bin/mv": "c5ef5f09e99844e7c49049d78ed26e23ff0e8b65a04da9ac2d62164882b9945e",
    "usr/bin/nice": "2f92f24856db2e178fd91b02d28a5dbe0b4678de62738edfde0ece66b0f57c5d",
    "usr/bin/nl": "14f7165df986194d9465a0cc042b06bc5a288a0679b24bd4dbe34738378218b3",
    "usr/bin/nohup": "a96e842392e123ef9f19de56feb2d6ee2d64c9f8c098916a295db48f34279d76",
    "usr/bin/nproc": "5d25a8867b414553be24f2aa1c37bb90295f7dae8c1d25e4cedd57ee1f18e1cc",
    "usr/bin/numfmt": "48e1b618b3609111141ff6276723c85454a1a93539bf6d8dce0532b0911c4fcf",
    "usr/bin/od": "4effe765b188099f41fcb8ac6009d065b0859a97f1b2dd50c222dee0843195c6",
    "usr/bin/paste": "9d0ac518136b059c37f8e6dbad3a6a091067ab160957e83870be9302de19a683",
    "usr/bin/pathchk": "5f983766076aed4595f05e36cb6af296e2c40f228766beb21fbd73501382c92d",
    "usr/bin/pinky": "ee1640218c549bb9bbd15f237927b401c77746c2cca85267d49ce43f3e81e036",
    "usr/bin/pr": "ab4236e6fff5bbbcfb32b97318f726d90cf8084430a83958fc65ad25458dc200",
    "usr/bin/printenv": "7522ab6ff863af560dc7ffc55e534d75b828c36972a60016a85db25a66d8c2de",
    "usr/bin/printf": "e6b0e5cee964f1bbee2111700cabb1b1c9d15821b062f197dd8efa2993d202ab",
    "usr/bin/ptx": "8aef56e62f0f15214c2a1776d626e5e3d68271fecb24e89730ea4a7ebf30208b",
    "usr/bin/pwd": "f173f66d77b31d7e49036a3bf9b06eb12d21a067fc030e4ba8a456608f925bfa",
    "usr/bin/readlink": "4c6117ae99adf14e90ee49c860ca6f827db657423d0d0b3e4f6eb29d39daebe0",
    "usr/bin/realpath": "3e57a30f3d83065ac5a5feaf47b5c0fe94bac4207b9d9ce148caac7359b68a89",
    "usr/bin/rm": "78721a1709e77e74163f73067cef7049496463325adb300f4b7fd6155fca1c62",
    "usr/bin/rmdir": "a5f021a2a7ebbde761e035114aacc1ef071bbc81d85e6431b843d9e25a0ce85f",
    "usr/bin/runcon": "5e288f0fea94dbe22af3925d0fd5b985872b67563a21df91aa9b6fba90792553",
    "usr/bin/sed": "23f70dd6496d75419823039e1cebf95a2fd0508c6dfec72ac2352f7e08391dd5",
    "usr/bin/seq": "1382e6983a5e69b202a5941483b5208157eda15aace592c7ee75497cb7123ee1",
    "usr/bin/sha1sum": "47b1f603c9ff71d4c0c9d0d9ad13bd42fe9a237486575740b45ec4efde4f26fd",
    "usr/bin/sha224sum": "d59ea80676ccd2ceccd1c9cf2b9c1830105b206ad1bf1f0bc52f97dc884f0ed8",
    "usr/bin/sha256sum": "4d2db56c867e5324e0084c9e897f6360d37517de77ac96f2bd31494223d69a60",
    "usr/bin/sha384sum": "b5dfceef2d136a0bf53869f02f06e575d60605587d580a42df314cbb3d4158d4",
    "usr/bin/sha512sum": "c87c752c3efd76a57d69707046751c2d53882c51e928aefc9fff9b664af51f73",
    "usr/bin/shred": "53c3953742d4affbd5d25f30afc12aa7d697e36392c89a6b4b1fd4a4c5ec5ee8",
    "usr/bin/shuf": "d3b375c27942c021dd4e8ee08b68eb2834f721bd7f1f92cb8d2df3f4363b6e2d",
    "usr/bin/sleep": "8ac215ec4c1ce4a9c23a10cd3e5898d60419bdfab1ac7444d6bdd1690701de24",
    "usr/bin/sort": "0052ad741146f4c344e61a9606b37209df7113ae9d569c620d1640e176d982d3",
    "usr/bin/split": "5f9cc578c48bce4f13a1edbc3bec537308387680b94078723049c9a2b4818bc1",
    "usr/bin/stat": "166809d4415b69e598e9ad20539e85223394cb7db38903b0b0a9104a13434739",
    "usr/bin/stty": "d97de2a71a1f040a5213e95ea510470e93ff88cfde3d3fc639bc5e56352cd30f",
    "usr/bin/sum": "39ccec54224de9e9bdb13b5f504f1e7ce8a598efd4cc6c105ae4f4c7e76b43fb",
    "usr/bin/sync": "e26bfa29a87f5b859bf0281e6b6e5d6aa3e2e5e68f6b72698a4a1dc6158a2974",
    "usr/bin/tac": "c881001d336258d2df953d11aa1aa5bebda797057c78c49934c3e4410e515f1e",
    "usr/bin/tail": "03806be6481b4232405b9a16cb6d2a615977f12b2fd49fc6eabcefc6c6abbbdc",
    "usr/bin/tee": "743845c7f838dfb667f5557ae4f7144fe1ca329b94bd8fc2b23029a705f67e51",
    "usr/bin/test": "f789529392eab055ddbd6d4e3f44f6499ce7706ed623078c704406bc9f085b53",
    "usr/bin/timeout": "12690a043dfd555a6c14ccc1564f5649c18f1762c0d6ff66729948130898ec52",
    "usr/bin/touch": "7b8215bcfe35218b0c084d89a2e0c42d921b94a7d92af525e72bbb460c68b9dc",
    "usr/bin/tr": "35ee22fe3bc5387017902f243d19f5d967e74d9f682b10d1c25fe0bce2b03733",
    "usr/bin/true": "8a63c98320173f79e263115e10cefc170155e47d1fd4b5a70e4429d2699cae28",
    "usr/bin/truncate": "e6ec904a5419d3cf75b44f889e710f04bc31ee542b60d0127f440cbc6b4616f0",
    "usr/bin/tsort": "422f7669dd3553399adb338d6c98abc1ff837a632c893288ec9b5c4196a977ee",
    "usr/bin/tty": "56dcf7e6fdd82b86d9d72b9504f02a3c997557910ebba3145ae2532102297d85",
    "usr/bin/uname": "c6e023b172383fae5318c600e6f2f3a153513df62bf06ad6c9269296d2a78e89",
    "usr/bin/unexpand": "64e62b9c17ffe5842dcfffbdd509fde0d928574feb1244640d222768d7aa7d57",
    "usr/bin/uniq": "d41e6d21d82a59878ce50fd5a8ec60d0ca33e107b52d6f633fa40bddb953a764",
    "usr/bin/unlink": "82c2871463fe1f21c481814743d9fa066d8b40dbd24c2f8d3c12a6cb0363294b",
    "usr/bin/users": "850b8def70b7fc881f63b600af5cafbbc6a959f7bd45502418f145e296a025ae",
    "usr/bin/vdir": "87bb5a8f389849bd1778f3aab69ec7df945e0302d9faa02747099c281abc8a1b",
    "usr/bin/wc": "9005273a966c875547a4317288bdd92e7b2aa49ad86bc9978121242106405e6b",
    "usr/bin/who": "a20bd855ecd154a0c621996c7144540b68abff50768f12c065a36a114cc9fa00",
    "usr/bin/whoami": "5b1df9f84f9037e9c7527c0ce2cf60dde102daeeca7264dcb570a3c037b11aec",
    "usr/bin/xargs": "fa3818410ee7be85ca1484ce44e7c3043fb2d0b8402b42dcd9c3ffca78eb02fa",
    "usr/bin/yes": "f7bee5c97e510592cc16f088ecfb6a2af84d61ad5821abfb2628b43850e9551e",
    "lib/x86_64-linux-gnu/libacl.so.1": "1f5247285409ec89990e9fe384d78dfb2ae6ec8e210a2657073babc8d6b7e54f",
    "lib/x86_64-linux-gnu/libattr.so.1": "5651ee014f2f42621f80995f44c10b478a0781fbfc54d2d120fb22df35ba3f22",
    "lib/x86_64-linux-gnu/libgmp.so.10": "0ccdfb6d6f5c039465f6d002cf7e4c072d48ac6a2cffc8dd6c748dec31592804",
    "lib/x86_64-linux-gnu/libjq.so.1": "1d776b7a6d64cdbe08845df06deb47fa5f2059c5824d435edc10c421dc061916",
    "lib/x86_64-linux-gnu/libmpfr.so.6": "2156351fa3dedd04a7381c6ac7a8a26efa2d6fb08b80f8a2d644ccdd653710ae",
    "lib/x86_64-linux-gnu/libonig.so.5": "373f89146c922f948c69197f80a9b321a2689666de1b70ca3cee09e6f765fa42",
    "lib/x86_64-linux-gnu/libpcre2-8.so.0": "6075a70c30fd7216b9214ae50f2def0ce835092b034088ed9bd64c6a376c740f",
    "lib/x86_64-linux-gnu/libselinux.so.1": "0ec0843463f90e227b0e138e1f379774f50b5514bd7f5dbd4c8a87aca0aa6670",
    "lib/x86_64-linux-gnu/libsigsegv.so.2": "deb2b527b15164aba628af4279dadc9a86d8870b7e5adb9cbcd24de44110c3b7",
}
PYTHON_LIBS_NAME = "python-libs.tar"
PYTHON_LIBS_SHA256 = "6705f1ef0bb0792a63b77c2f44c620dadb9f7f2aa01d50e901a9edad589e8fa9"


def trusted_file(path: Path) -> None:
    if not path.is_absolute():
        raise RuntimeError("Profile asset must be an absolute root-owned path")
    for candidate in (path, *path.parents):
        info = candidate.lstat()
        expected = stat.S_ISREG if candidate == path else stat.S_ISDIR
        if not expected(info.st_mode) or info.st_uid != 0 or info.st_mode & 0o022:
            raise RuntimeError("Pool assets must be root-owned and not writable by the service")


def verify_assets(assets: Path) -> None:
    trusted_file(assets / "launcher.pyz")
    trusted_file(assets / "host-net.txt")
    for folder, pins in (("runtime", RUNTIME_HASHES), ("image", IMAGE_HASHES),
                         ("image", BASH_IMAGE_HASHES), (".", {PYTHON_LIBS_NAME: PYTHON_LIBS_SHA256})):
        for name, digest in pins.items():
            path = assets / folder / name
            trusted_file(path)
            if folder == "runtime" and not os.access(path, os.X_OK, effective_ids=True):
                raise RuntimeError(f"Pinned runtime is not executable: {name}")
            with path.open("rb") as asset:
                if hashlib.file_digest(asset, "sha256").hexdigest() != digest:
                    raise RuntimeError(f"Pinned asset does not match: {folder}/{name}")


def _stage_archive_libs(archive: Path, root: Path) -> None:
    with tarfile.open(archive, "r:") as tar:
        for member in tar:
            path = PurePosixPath(member.name)
            if (member.type != tarfile.REGTYPE or path.is_absolute() or ".." in path.parts
                    or str(path) != member.name or member.name in IMAGE_HASHES or member.name in BASH_IMAGE_HASHES
                    or not member.name.startswith(("usr/lib/python3.12/", "lib/x86_64-linux-gnu/"))):
                raise RuntimeError("Unexpected entry in the pinned Python library archive")
            target = root / path
            target.parent.mkdir(parents=True, exist_ok=True)
            with tar.extractfile(member) as source, target.open("xb") as dest:
                shutil.copyfileobj(source, dest)
            target.chmod(0o444)


def runtime_command(assets: Path, work: Path) -> list[str]:
    return [str(assets / "runtime/runsc"), f"--root={work / 'state'}", "--network=none",
            "--platform=systrap", "--gvisor-marker-file", "--ignore-cgroups", "--directfs=false"]


def stage_bundle(assets: Path, work: Path) -> None:
    root = work / "rootfs"
    for name in (*IMAGE_HASHES, *BASH_IMAGE_HASHES):
        source = assets / "image" / name
        target = root / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
        target.chmod(0o555 if name.startswith(("usr/bin/", "lib")) else 0o444)
    _stage_archive_libs(assets / PYTHON_LIBS_NAME, root)
    for alias in ("python", "python3"):
        (root / "usr/bin" / alias).hardlink_to(root / "usr/bin/python3.12")
    for directory in ("proc", "tmp", "dev", "input", "output"):
        (root / directory).mkdir()
    script = root / "entrypoint.py"
    script.write_text(GUEST)
    script.chmod(0o444)
    for path in (root, *root.rglob("*")):
        if path.is_dir():
            path.chmod(0o755)
    config = {
        "ociVersion": "1.1.0",
        "root": {"path": "rootfs", "readonly": True},
        "process": {
            "terminal": False, "user": {"uid": 65534, "gid": 65534},
            "args": ["/usr/bin/python3.12", "-I", "-B", "-S", "/entrypoint.py"],
            "cwd": "/", "env": ["LC_ALL=C"], "noNewPrivileges": True,
            "capabilities": {key: [] for key in ("bounding", "effective", "inheritable", "permitted", "ambient")},
        },
        "mounts": [
            {"destination": "/proc", "type": "proc", "source": "proc", "options": ["nosuid", "nodev", "noexec"]},
            {"destination": "/input", "type": "bind", "source": "/job/input",
             "options": ["bind", "ro", "nosuid", "nodev", "noexec"]},
            {"destination": "/output", "type": "bind", "source": "/job/output",
             "options": ["bind", "rw", "nosuid", "nodev", "noexec"]},
            {"destination": "/tmp", "type": "tmpfs", "source": "tmpfs",
             "options": ["size=256k", "mode=1777", "nosuid", "nodev", "noexec"]},
        ],
        "linux": {"namespaces": [{"type": kind} for kind in ("pid", "network", "ipc", "uts", "mount")]},
    }
    (work / "config.json").write_text(json.dumps(config))
