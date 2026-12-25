#!/usr/bin/env bash

#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

set -eo pipefail

# Fails when a built native library contains instructions the deployment CPUs do not
# implement. A library built with `-C target-cpu=native` on another machine (e.g. in
# Docker on Apple Silicon) crashes the executor with SIGILL as soon as one of them
# executes. build-native.sh runs this check after every Linux build; the instruction
# sets allowed here must stay in sync with its default RUSTFLAGS.
#
# Usage: check-native-isa.sh <library> [<os>-<arch>]
# The platform tag defaults to the current machine. Tags without a profile are skipped.

lib="$1"
platform_tag="${2:-}"

fail() {
    echo "check-native-isa: ERROR: $*" >&2
    exit 1
}

[ -n "$lib" ] || fail "usage: check-native-isa.sh <library> [<os>-<arch>]"
[ -f "$lib" ] || fail "library not found: $lib"
command -v objdump >/dev/null 2>&1 || fail "objdump not found, cannot inspect $lib"

if [ -z "$platform_tag" ]; then
    case "$(uname -s)" in
        Linux*)   os_tag="linux" ;;
        Darwin*)  os_tag="macos" ;;
        MINGW*)   os_tag="windows" ;;
        *)        os_tag="unknown" ;;
    esac
    case "$(uname -m)" in
        x86_64|amd64)  arch_tag="x86_64" ;;
        aarch64|arm64) arch_tag="aarch64" ;;
        *)             arch_tag="$(uname -m)" ;;
    esac
    platform_tag="${os_tag}-${arch_tag}"
fi

# Allowed instruction sets:
# - linux-aarch64: Kunpeng-920. `lscpu` flags: fp asimd aes pmull sha1 sha2 crc32 atomics
#   fphp asimdhp asimdrdm jscvt fcma asimddp asimdfhm. Everything newer that LLVM may
#   generate on its own is rejected.
# - linux-x86_64: Hygon C86 5380. AVX2, FMA, BMI1/2, AES-NI, PCLMULQDQ, SHA-NI; no
#   AVX-512, XOP, FMA4, TBM.
case "$platform_tag" in
    linux-aarch64) arch="aarch64" ;;
    linux-x86_64)  arch="x86_64" ;;
    *)
        echo "check-native-isa: no instruction-set profile for [$platform_tag], skipping"
        exit 0
        ;;
esac

# The library must match the platform it is going to be packaged for. GNU objdump
# names the x86-64 architecture "i386:x86-64", LLVM objdump "x86_64".
obj_arch="$(objdump -f "$lib" | awk '/^architecture:/ { print $2; exit }' | tr -d ',')"
case "$arch:$obj_arch" in
    aarch64:aarch64 | x86_64:i386:x86-64 | x86_64:x86_64) ;;
    *) fail "[$obj_arch] architecture in $lib, expected [$arch] for $platform_tag" ;;
esac

# AVX-512 instructions that only exist in EVEX encoding, i.e. that cannot be told from
# an allowed AVX/AVX2 instruction by their operands. Embedded broadcasts, mask and zmm
# registers are matched on the operands themselves. Gathers are not listed: with xmm and
# ymm operands they are AVX2, and their EVEX forms use a mask or zmm register.
x86_evex_only="vpermb|vpermi2b|vpermt2b|vpmultishiftqb|vpcompress[bwdq]|vpexpand[bwdq]"
x86_evex_only+="|vpshld[bwdq]|vpshrd[bwdq]|vpopcnt[bwdq]|vpshufbitqmb"
x86_evex_only+="|vpmadd52[lh]u?q|valign[dq]|vpermw"
x86_evex_only+="|vpermt2[dq]|vpermi2[dq]|vpternlog[dq]|vpbroadcastm(b2q|w2d)|vpconflict[dq]"
x86_evex_only+="|vextract[if]64x4|vinsert[if]64x4|vextract[if]32x8|vinsert[if]32x8"
x86_evex_only+="|vpblendm[bwdq]|vprol[dq]|vprorv?[dq]|vpabsq|vp?max[su]q|vp?min[su]q|vpsrav?q"
x86_evex_only+="|vscalef[a-z]+|vrcp(14|28)|vrsqrt(14|28)|vgetexp|vgetmant|vfpclass|vreduce"
x86_evex_only+="|vrndscale|vfixupimm|vrange|vexp2|vshuf(f32x4|f64x2|i32x4|i64x2)|vtestnm"
x86_evex_only+="|vpmov(m2[bwdq]|[bwqd]2m|[u]?s?(db|dw|qb|qd|qw|wb))|vmovdq[au](8|16|32|64)"
x86_evex_only+="|kmov[bwdq]?|vscatter[a-z]+|vpscatter[a-z]+"

# Instructions of extensions the deployment CPUs lack that are not EVEX-encoded. This
# covers what `-C target-cpu=native` enables on CPUs without AVX-512 as well, such as
# Alder Lake and newer desktop CPUs (AVX-VNNI, GFNI, VAES, ...) and Zen 4.
x86_newer="clwb|rdpid|movdiri|movdir64b|enqcmds?|serialize|pconfig|pcommit|wbnoinvd"
x86_newer+="|prefetchwt1|wrpkru|rdpkru|incssp[dq]|rdssp[dq]|saveprevssp|rstorssp"
x86_newer+="|wruss[dq]|setsspsyscall|clrssbsy|testui|clui|stui|senduipi|uiret|xbegin|xend|xabort"
x86_newer+="|tilerelease|tilezero|tileloadd|tilestored|tdp[a-z0-9]+"
x86_newer+="|vpdp[bw][su][su]ds?|vdpbusds?|vp4dp[a-z]+|v4fn?madds?[ps]|vgf2p8[a-z0-9]+|vsha512[a-z0-9]*"
x86_newer+="|vp2intersect[dq]|vdbpsadbw|vdpbf16ps|vcvtne(ps2bf16|2ps2bf16)[a-z]*"
x86_newer+="|cldemote|hreset|umonitor|umwait|tpause|cmpccxadd|aadd|aand|aandn|aor|axor|urdmsr|uwrmsr"
x86_newer+="|vphadd(bw|bd|bq|wd|wq|dq)|vphsub(bw|bd|bq|wd|wq|dq)|vprot[bwdq]|vpshl[bwdq]|vpsha[bwdq]"
x86_newer+="|vpmac[a-z]+|vpmads[a-z]+|vpcmov|vpcom[u]?[bdqw]|vpperm|vfrcz(ps|pd|ss|sd)"
x86_newer+="|vfmadd(ps|pd|ss|sd)|vfmsub(ps|pd|ss|sd)|vfnmadd(ps|pd|ss|sd)|vfnmsub(ps|pd|ss|sd)"
x86_newer+="|blcfill|blci|blcic|blcmsk|blcs|blsfill|blsic|t1mskc|tzmsk|llwpcb|slwpcb|lwpval|lwpins"

# SVE instructions that have no z/p register operand.
aarch64_sve="addvl|addpl|cntb|cntd|cnth|cntw|decb|decd|dech|decw|incb|incd|inch|incw"
aarch64_sve+="|pnext|pfalse|ptrue|pinvalid|rdvl|setffr"
aarch64_sve+="|whilelt|whilele|whilelo|whilels|whilegt|whilege|whilehi|whilehs|wrffr"

# Functions whose SIMD kernels are compiled with an explicit `#[target_feature]` and
# only called after a runtime CPU check by their crate. They contain instructions
# beyond the target instruction set in every build, including a fully generic one,
# and are safe to keep.
case "$arch" in
    # blake3 selects its platform with avx512_detected() and friends; its assembly
    # kernels are C symbols with a leading underscore (_blake3_hash_many_avx512, ...).
    # unicode-width calls fearless_simd kernels after is_x86_feature_detected!.
    x86_64)  guarded_kernels="<_?blake3_[a-z0-9_]+_(avx512|sse41|sse2)>|fearless_simd[0-9]+generated[0-9]+avx512" ;;
    # sha2: cpufeatures!("sha3") selects sha512::compress512 at runtime
    aarch64) guarded_kernels="4sha26sha512" ;;
esac

if ! objdump -d --no-show-raw-insn "$lib" | awk -v arch="$arch" -v lib="$lib" \
    -v x86_evex_only="$x86_evex_only" -v x86_newer="$x86_newer" \
    -v aarch64_sve="$aarch64_sve" -v guarded_kernels="$guarded_kernels" '
    /^[0-9a-f]+ <.*>:$/ {
        guarded = ($0 ~ guarded_kernels)
        next
    }
    # Instruction lines look like "   12d6b74:\teor3\tv0.16b, v0.16b, ..."
    $1 ~ /^[0-9a-f]+:$/ && NF >= 2 {
        total++
        if (guarded) {
            guarded_total++
            next
        }
        # LLVM objdump prefixes instructions that exist in both encodings with {vex} or
        # {evex}, and objdump prints bytes it cannot decode as "(bad)", "<unknown>" or a
        # data directive. The lists below cannot be complete, so anything that could not
        # be decoded is rejected as well: the libraries built with the documented flags
        # contain no such bytes.
        m = tolower(($2 ~ /^[{](vex|evex|rex2)[}]$/) ? $3 : $2)
        hit = ""
        if (m ~ /^[.(<]/) {
            hit = "bytes objdump cannot decode"
        } else if (arch == "aarch64") {
            if (m ~ /^(eor3|bcax|xar|rax1|sha512[a-z0-9]*|sm3[a-z0-9]*|sm4[a-z0-9]*)$/)
                hit = "SHA3 / SM3 / SM4 (ARMv8.4)"
            else if (m ~ /^(ldapr[bh]?|ldapur[bh]?|stlur[bh]?)$/)
                hit = "RCPC (ARMv8.3)"
            else if (m ~ /^(bfmmla|bfmlal[bt]|bfmlsl[bt]|bfcvtn2?|bfcvtnt|smmla2?|ummla2?|usmmla2?|smmls|ummls|usmmls|fmmla)$/)
                hit = "BF16 / I8MM / F32MM (ARMv8.6)"
            else if (m ~ /^(frint32[zx]|frint64[zx]|setf8|setf16|rmif|axflag|xaflag)$/)
                hit = "FRINTTS / FLAGM (ARMv8.5)"
            else if (m == "rndr" || m == "rndrrs" || $0 ~ /s3_3_c2_c4_[01]/)
                hit = "RNG (ARMv8.5)"
            else if (m == "ld64b" || m == "st64b")
                hit = "LS64 (ARMv8.7)"
            # spelled out instead of cpy[a-z]{1,3}: mawk, the awk of the build images,
            # does not support interval expressions
            else if (m ~ /^cpy(fp|fp16|bl)?(r|m|mr|e|er)?$/ || m ~ /^setg(p|m)?(r|e|er)?$/)
                hit = "MOPS (ARMv8.8)"
            else if (m ~ ("^(" aarch64_sve ")$"))
                hit = "SVE / SME"
            else {
                # SVE and SME use predicate registers p0-p15 and scalable vectors z0-z31
                for (i = 3; i <= NF; i++) {
                    t = $i
                    gsub(/[][{}(),]/, "", t)
                    sub(/\/.*/, "", t)   # p0/z, p1/m
                    if (t ~ /^(z[0-9]+|p[0-9]+)(\.[a-z0-9]+)?$/ || t ~ /^(za|zt[0-9]+)$/) {
                        hit = "SVE / SME"
                        break
                    }
                }
            }
        } else {
            # %k1{a}, %zmm3, {1to8} and {z} only exist in EVEX encoding; so do the
            # 256-bit forms of the AES-NI instructions (VAES) and VPCLMULQDQ, which
            # binutils 2.31 prints as vpclmulhqlqdq and the like, while their 128-bit
            # forms are plain AVX
            if ($0 ~ /%zmm[0-9]+|%k[0-7]([^0-9]|$)|[{]1to[0-9]+[}]|[{]z[}]/ || m ~ ("^(" x86_evex_only ")$") ||
                ((m ~ /^vaes|vpclmul/) && $0 ~ /%ymm[0-9]+/))
                hit = "AVX-512"
            else if (m ~ ("^(" x86_newer ")$") || (m ~ /^v[a-z]+ph$/ && m != "vcvtph2ps" && m != "vcvtps2ph"))
                hit = "x86 extension beyond the deployment CPUs (AVX-VNNI / GFNI / VAES / XOP / FMA4 / TBM / ...)"
        }
        if (hit != "") {
            count[hit]++
            if (example[hit] == "")
                example[hit] = $0
        }
    }
    END {
        printf "check-native-isa: %d instructions inspected in [%s] for [%s]\n", total, lib, arch
        printf "check-native-isa: %d of them inside runtime-dispatched SIMD kernels (%s)\n", guarded_total, guarded_kernels
        failed = (total == 0)
        for (h in count) {
            failed = 1
            printf "check-native-isa: %d x %s\n    %s\n", count[h], h, example[h]
        }
        if (failed) {
            print "check-native-isa: FAILED, the library uses instructions the deployment CPUs do not implement"
            exit 1
        }
        print "check-native-isa: OK"
    }
'; then
    fail "see the instructions listed above; rebuild with the RUSTFLAGS documented in build-native.sh"
fi
