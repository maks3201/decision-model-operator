# Changelog

## [0.7.2](https://github.com/maks3201/decision-model-operator/compare/v0.7.1...v0.7.2) (2026-11-30)


### Bug Fixes

* **deps:** update dependencies and bump opentelemetry to v1.47.0 ([#241](https://github.com/maks3201/decision-model-operator/issues/241)) ([9e0fcf0](https://github.com/maks3201/decision-model-operator/commit/9e0fcf00247c2a5176984fb0779f3eb56e60f08c))

## [0.7.1](https://github.com/maks3201/decision-model-operator/compare/v0.7.0...v0.7.1) (2026-11-13)


### Bug Fixes

* **deps:** require Go 1.26.11 for the net/http fix ([#227](https://github.com/maks3201/decision-model-operator/issues/227)) ([8d9176d](https://github.com/maks3201/decision-model-operator/commit/8d9176d3e93d136439eb81d0cfebb73239338847))
* **e2e:** load kind images for the node platform only ([#230](https://github.com/maks3201/decision-model-operator/issues/230)) ([54eaef0](https://github.com/maks3201/decision-model-operator/commit/54eaef0b8f5971d0a9f6b54328edd799041cbbcd))

## [0.7.0](https://github.com/maks3201/decision-model-operator/compare/v0.6.1...v0.7.0) (2026-10-26)


### Features

* make Ollaya 0.18.0 the default runtime ([#204](https://github.com/maks3201/decision-model-operator/issues/204)) ([00a8340](https://github.com/maks3201/decision-model-operator/commit/00a83400646f333da267d1d9755c63e76766c79f))
* serve the scale subresource so KEDA and HPA can target a DecisionModel ([#205](https://github.com/maks3201/decision-model-operator/issues/205)) ([007b667](https://github.com/maks3201/decision-model-operator/commit/007b6671af8ba1c44394e06f429ae099f9f28996))


### Bug Fixes

* **ci:** serialize pull request e2e and use patched Go ([#201](https://github.com/maks3201/decision-model-operator/issues/201)) ([dbaa65e](https://github.com/maks3201/decision-model-operator/commit/dbaa65e0ec80182cf9868c43b651ac354a6a13bb))
* harden evaluation scoring against non-finite values and oversized levels ([#203](https://github.com/maks3201/decision-model-operator/issues/203)) ([6cf9bee](https://github.com/maks3201/decision-model-operator/commit/6cf9bee454f75d79cb3923af2941269de6bfd4b3))

## [0.6.1](https://github.com/maks3201/decision-model-operator/compare/v0.6.0...v0.6.1) (2026-10-20)


### Bug Fixes

* cap condition and Event messages at the API limits ([a20d8a2](https://github.com/maks3201/decision-model-operator/commit/a20d8a226bf64a2dbf9091845f2df51004d40164))
* keep missing and unscorable answers out of ECE and Brier ([a20d8a2](https://github.com/maks3201/decision-model-operator/commit/a20d8a226bf64a2dbf9091845f2df51004d40164))
* treat 404 MODEL_NOT_FOUND during evaluation as transient ([a20d8a2](https://github.com/maks3201/decision-model-operator/commit/a20d8a226bf64a2dbf9091845f2df51004d40164))

## [0.6.0](https://github.com/maks3201/decision-model-operator/compare/v0.5.1...v0.6.0) (2026-10-18)


### Features

* pull pinned models by digest on Ollaya 0.13.0 and make it the default runtime ([#184](https://github.com/maks3201/decision-model-operator/issues/184)) ([4aea440](https://github.com/maks3201/decision-model-operator/commit/4aea440deacab13438f0447a8be55cb4d32dbaf0))

## [0.5.1](https://github.com/maks3201/decision-model-operator/compare/v0.5.0...v0.5.1) (2026-10-13)


### Bug Fixes

* bound Recreate stable-stop wait ([#165](https://github.com/maks3201/decision-model-operator/issues/165)) ([aa80a7b](https://github.com/maks3201/decision-model-operator/commit/aa80a7b393fdf7dd79b070406bc1c9ca21bfa87e))
* **chart:** refuse more than one manager replica without leader election ([#177](https://github.com/maks3201/decision-model-operator/issues/177)) ([a3ae3af](https://github.com/maks3201/decision-model-operator/commit/a3ae3af043ac249493447e504536e6139babe371))
* clear the Recreate stop marker when the spec returns to a failed revision ([2e06304](https://github.com/maks3201/decision-model-operator/commit/2e06304442339a1751a6a4822f1ba97161f2b212))
* do not fail a prefetch as DigestMismatch when the manifest cannot be read ([#174](https://github.com/maks3201/decision-model-operator/issues/174)) ([fad7194](https://github.com/maks3201/decision-model-operator/commit/fad7194f31e0325de54afc9907e48afc51247411))
* do not park a candidate for manual approval while the stable is stopped for a Recreate rollout ([660d49c](https://github.com/maks3201/decision-model-operator/commit/660d49ca0ccfee30f3693054a13f160cc43ab9aa))
* do not re-render a legacy stable when its Deployment cannot be read ([2e06304](https://github.com/maks3201/decision-model-operator/commit/2e06304442339a1751a6a4822f1ba97161f2b212))
* drop the candidate manifest when the spec reverts to a failed revision ([#176](https://github.com/maks3201/decision-model-operator/issues/176)) ([3abaa9e](https://github.com/maks3201/decision-model-operator/commit/3abaa9e55b6a6d611e0030c20703530bf46c1ff3))
* end the store and load stabilization grace at promotion plus the Starting timeout ([#178](https://github.com/maks3201/decision-model-operator/issues/178)) ([824fd51](https://github.com/maks3201/decision-model-operator/commit/824fd51b07f0dff26e90a0fec9e8f3d8fddbb95c))
* finish a Recreate rollout as Recreate after the stable is stopped, including a replacement candidate ([2e06304](https://github.com/maks3201/decision-model-operator/commit/2e06304442339a1751a6a4822f1ba97161f2b212))
* keep a freshly promoted stable while its store recovers or its model loads ([#173](https://github.com/maks3201/decision-model-operator/issues/173)) ([4f3a0c4](https://github.com/maks3201/decision-model-operator/commit/4f3a0c49d696537e5a77de9c8a063a07ec08579c))
* keep admission-added Service port fields instead of rewriting them every reconcile ([2e06304](https://github.com/maks3201/decision-model-operator/commit/2e06304442339a1751a6a4822f1ba97161f2b212))
* remove the manifest ConfigMap of a candidate whose admission did not persist ([660d49c](https://github.com/maks3201/decision-model-operator/commit/660d49ca0ccfee30f3693054a13f160cc43ab9aa))

## [0.5.0](https://github.com/maks3201/decision-model-operator/compare/v0.4.0...v0.5.0) (2026-10-11)


### Features

* **chart:** queued-rollout alert, macro-F1 in alerts and dashboard ([#97](https://github.com/maks3201/decision-model-operator/issues/97)) ([ab6bc88](https://github.com/maks3201/decision-model-operator/commit/ab6bc880efac08b9e9c9dd20f475fe92e0c1732b))
* co-locate replicas on a ReadWriteOnce store ([#86](https://github.com/maks3201/decision-model-operator/issues/86)) ([1e9891b](https://github.com/maks3201/decision-model-operator/commit/1e9891b1c73bd1befbd3c50e9c37765279c2e484))
* decisionmodel_condition metric for Ready and Degraded ([#139](https://github.com/maks3201/decision-model-operator/issues/139)) ([6390797](https://github.com/maks3201/decision-model-operator/commit/6390797dabe887f5f074f04c0229656f41bb1200))
* DecisionModelStoreRecoveryStuck alert ([#141](https://github.com/maks3201/decision-model-operator/issues/141)) ([29553bf](https://github.com/maks3201/decision-model-operator/commit/29553bf3344da28ba1083955a0d58f67ca9ba4fc))
* default to Ollaya 0.12.1 ([#132](https://github.com/maks3201/decision-model-operator/issues/132)) ([bde3308](https://github.com/maks3201/decision-model-operator/commit/bde3308b55c2837ffdd22e1e5d20323400fa0210))
* **eval:** macro-F1 evaluation gates ([#84](https://github.com/maks3201/decision-model-operator/issues/84)) ([7f48ec1](https://github.com/maks3201/decision-model-operator/commit/7f48ec1de3ac45b857d1554f3ec2de11961e48be))
* **metrics:** macro-F1 gauge and Recreate stop/restore results ([#96](https://github.com/maks3201/decision-model-operator/issues/96)) ([77aa4c6](https://github.com/maks3201/decision-model-operator/commit/77aa4c642100740b34f8cb06fd220c9fdbc275cb))
* **ollaya:** seed the prefetch manifest from a mounted ConfigMap ([#91](https://github.com/maks3201/decision-model-operator/issues/91)) ([737408c](https://github.com/maks3201/decision-model-operator/commit/737408cb5ee763c9e9ebdc3de7da78922ef49a8d))
* Recreate rollout strategy; maintain the stable while queued ([#93](https://github.com/maks3201/decision-model-operator/issues/93)) ([6072368](https://github.com/maks3201/decision-model-operator/commit/6072368ea589d68806f0ff309cde3caea2d5d09e))


### Bug Fixes

* a manager flag change never rolls a running stable ([#116](https://github.com/maks3201/decision-model-operator/issues/116)) ([44c2015](https://github.com/maks3201/decision-model-operator/commit/44c2015a7329e053ffeed73f7b3761189f989c88))
* a registry flag change never rolls a running revision ([#120](https://github.com/maks3201/decision-model-operator/issues/120)) ([97bc6d2](https://github.com/maks3201/decision-model-operator/commit/97bc6d2a05cd024996647c2bd6e63e6ccee9db3b))
* classify only availability errors as transient prefetch failures ([#155](https://github.com/maks3201/decision-model-operator/issues/155)) ([fa62387](https://github.com/maks3201/decision-model-operator/commit/fa623875e61ae2034f424e25c20299adfdf86ae7))
* durable rollout admission, manifest lifecycle, Recreate rollback ([#95](https://github.com/maks3201/decision-model-operator/issues/95)) ([7fc030f](https://github.com/maks3201/decision-model-operator/commit/7fc030f43910873b1596de9e614144ded644100b))
* **eval:** count missing answers in macro-F1 and bound the status ([#87](https://github.com/maks3201/decision-model-operator/issues/87)) ([ee86ba4](https://github.com/maks3201/decision-model-operator/commit/ee86ba4a853c5044103c03b26a47f5641df702cc))
* harden Recreate rollback, rollout reservations, manifest repair ([#99](https://github.com/maks3201/decision-model-operator/issues/99)) ([ed89bc1](https://github.com/maks3201/decision-model-operator/commit/ed89bc139082c089018f7867f37979085978e567))
* **ollaya:** report an unavailable seed file as SeedUnavailable ([#92](https://github.com/maks3201/decision-model-operator/issues/92)) ([8bb3463](https://github.com/maks3201/decision-model-operator/commit/8bb34632c34d937fe5a01419e305e40b70a6b6d5))
* read the fleet for rollout admission under the budget lock ([#109](https://github.com/maks3201/decision-model-operator/issues/109)) ([f2d98f7](https://github.com/maks3201/decision-model-operator/commit/f2d98f7d75bec6de5da169d49a213a9a13969d86))
* record the model's own registry host for explicit-host names ([#134](https://github.com/maks3201/decision-model-operator/issues/134)) ([a15b18f](https://github.com/maks3201/decision-model-operator/commit/a15b18f97ce523b248927a757364aa035ccdc960))
* recover a lost stable store during a rollout; re-check its registry host ([#133](https://github.com/maks3201/decision-model-operator/issues/133)) ([e68269c](https://github.com/maks3201/decision-model-operator/commit/e68269c9590d6f700fc9b95c7c34fa6eccf4d481))
* Recreate exits, honest Ready, quiet steady state + invariant tests ([#105](https://github.com/maks3201/decision-model-operator/issues/105)) ([b783294](https://github.com/maks3201/decision-model-operator/commit/b7832942f3a8e962ce927cd39a0765c11881b4d3))
* reject golden datasets with invalid questions before calling the runtime ([#157](https://github.com/maks3201/decision-model-operator/issues/157)) ([bdf3c13](https://github.com/maks3201/decision-model-operator/commit/bdf3c1335fc8c9aca1ca75530750819832efcb24))
* reject Recreate with evaluation and no minAccuracy with a clear message ([609b76e](https://github.com/maks3201/decision-model-operator/commit/609b76e42d9fff2ba105f35923d5c7fc3c47d387))
* release a Terminating stable store when nothing serves from it ([#148](https://github.com/maks3201/decision-model-operator/issues/148)) ([7ba18e3](https://github.com/maks3201/decision-model-operator/commit/7ba18e360e5cbdd18754149708d3698a46fa8c75))
* release the leader lease on shutdown so an upgrade hands over in seconds ([#140](https://github.com/maks3201/decision-model-operator/issues/140)) ([bf8d518](https://github.com/maks3201/decision-model-operator/commit/bf8d51886474a5bdbd3beb44823bde4a00534541))
* remove the finished prefetch Job that holds a deleted stable store ([#158](https://github.com/maks3201/decision-model-operator/issues/158)) ([d0cbe77](https://github.com/maks3201/decision-model-operator/commit/d0cbe776acf4018ee455ee3bfffb3626722a2c82))
* report stable store recovery while a candidate rolls out ([#137](https://github.com/maks3201/decision-model-operator/issues/137)) ([2ca9864](https://github.com/maks3201/decision-model-operator/commit/2ca9864a13daaaabde11e23745125d993243f48c))
* retry transient prefetch failures with backoff instead of giving up ([609b76e](https://github.com/maks3201/decision-model-operator/commit/609b76e42d9fff2ba105f35923d5c7fc3c47d387))

## [0.4.0](https://github.com/maks3201/decision-model-operator/compare/v0.3.0...v0.4.0) (2026-10-09)


### ⚠ BREAKING CHANGES

* refuse a new revision with an unpinned runtime image unless --allow-unpinned-runtime-images is set
* bind manual approval to the revision, evaluation policy and dataset

### Features

* 64-bit revision hashes and digest-pinned runtime images; Ollaya 0.12.0 is the default runtime ([a472e7c](https://github.com/maks3201/decision-model-operator/commit/a472e7c46add4e439721b3af1f161c3326537080))
* **api:** add spec.rollout.promotion (Automatic, EvaluationGated, Manual) ([323308f](https://github.com/maks3201/decision-model-operator/commit/323308f85d0cda9fba5f63010399fcc52860a1bb))
* **api:** add spec.runtimeVersion and pin the runtime across operator upgrades ([9128379](https://github.com/maks3201/decision-model-operator/commit/912837945a0707ec8632c6469517e12815a74eb9))
* **chart:** add a values schema and per-release Artifact Hub changes ([#22](https://github.com/maks3201/decision-model-operator/issues/22)) ([f6aea22](https://github.com/maks3201/decision-model-operator/commit/f6aea2213c97f1cc7e6ed0e058a9d48356254fb0))
* **chart:** optional PrometheusRule, Grafana dashboard and runbooks ([ea4024a](https://github.com/maks3201/decision-model-operator/commit/ea4024a22b370f4765ae261abd0014dda155ae53))
* **chart:** optional ServiceMonitor for the metrics Service ([995e621](https://github.com/maks3201/decision-model-operator/commit/995e62122c83cd0211e0fde6b160be83bd9b1d4f))
* **chart:** values for the runtime version policy and the rollout budget ([#42](https://github.com/maks3201/decision-model-operator/issues/42)) ([cc9a44c](https://github.com/maks3201/decision-model-operator/commit/cc9a44c251a6982294895a29565d099dcbb4087e))
* **eval:** per-question precision, recall and macro-F1 ([#34](https://github.com/maks3201/decision-model-operator/issues/34)) ([f03e2cf](https://github.com/maks3201/decision-model-operator/commit/f03e2cfbb41b42a94460ea17fb2761626fab2f21))
* **eval:** scoring helpers for score questions ([#40](https://github.com/maks3201/decision-model-operator/issues/40)) ([093c9d3](https://github.com/maks3201/decision-model-operator/commit/093c9d326e7b042466be1c1a83e5906227ec3f00))
* limit concurrent rollouts with --max-concurrent-rollouts ([9128379](https://github.com/maks3201/decision-model-operator/commit/912837945a0707ec8632c6469517e12815a74eb9))
* **metrics:** add decisionmodel_revision_info ([323308f](https://github.com/maks3201/decision-model-operator/commit/323308f85d0cda9fba5f63010399fcc52860a1bb))
* name models by digest in Events and echo the applied gates in status ([323308f](https://github.com/maks3201/decision-model-operator/commit/323308f85d0cda9fba5f63010399fcc52860a1bb))
* name the revision in promotion and rollback Events ([a472e7c](https://github.com/maks3201/decision-model-operator/commit/a472e7c46add4e439721b3af1f161c3326537080))
* **ollaya:** default resources for jevk5:latest, the first measured GGUF model ([#18](https://github.com/maks3201/decision-model-operator/issues/18)) ([ddf6d81](https://github.com/maks3201/decision-model-operator/commit/ddf6d816d5578fbb919aae7e85b1544f287587c1))
* **ollaya:** fail the prefetch Job fast on permanent download errors ([#43](https://github.com/maks3201/decision-model-operator/issues/43)) ([f673851](https://github.com/maks3201/decision-model-operator/commit/f67385145dc335fe3c69ba0bd5c820d087d97e4c))
* **ollaya:** name both digests when a prefetch finds a moved tag or a wrong manifest ([a472e7c](https://github.com/maks3201/decision-model-operator/commit/a472e7c46add4e439721b3af1f161c3326537080))
* **ollaya:** rebuild a store to the recorded digest from a seeded manifest ([995e621](https://github.com/maks3201/decision-model-operator/commit/995e62122c83cd0211e0fde6b160be83bd9b1d4f))
* **ollaya:** report UpstreamTagMoved when a pinned tag moved upstream ([ea4024a](https://github.com/maks3201/decision-model-operator/commit/ea4024a22b370f4765ae261abd0014dda155ae53))
* persist each revision's manifest so a lost store is rebuilt to the recorded digest ([a472e7c](https://github.com/maks3201/decision-model-operator/commit/a472e7c46add4e439721b3af1f161c3326537080))
* refuse a new revision with an unpinned runtime image unless --allow-unpinned-runtime-images is set ([a472e7c](https://github.com/maks3201/decision-model-operator/commit/a472e7c46add4e439721b3af1f161c3326537080))
* roll back to the previous model if the new one fails during a stabilization window ([#44](https://github.com/maks3201/decision-model-operator/issues/44)) ([b9c531e](https://github.com/maks3201/decision-model-operator/commit/b9c531ebd1b471e9962f9f21430f74ecaac4c186))
* separate Secret labels for API keys, eval datasets and download tokens ([9128379](https://github.com/maks3201/decision-model-operator/commit/912837945a0707ec8632c6469517e12815a74eb9))
* show active and candidate model, accuracy and reason in kubectl get ([323308f](https://github.com/maks3201/decision-model-operator/commit/323308f85d0cda9fba5f63010399fcc52860a1bb))
* show why a prefetch failed in status and Events ([#48](https://github.com/maks3201/decision-model-operator/issues/48)) ([050e50e](https://github.com/maks3201/decision-model-operator/commit/050e50ee3c7ae0152762b40b35cd7e2b0b189a7d))


### Bug Fixes

* a refused first rollout releases its in-flight candidate's workloads and rollout slot ([a472e7c](https://github.com/maks3201/decision-model-operator/commit/a472e7c46add4e439721b3af1f161c3326537080))
* bind manual approval to the revision, evaluation policy and dataset ([9128379](https://github.com/maks3201/decision-model-operator/commit/912837945a0707ec8632c6469517e12815a74eb9))
* count stabilizing revisions in the rollout budget; keep rollback protection until admitted ([995e621](https://github.com/maks3201/decision-model-operator/commit/995e62122c83cd0211e0fde6b160be83bd9b1d4f))
* **deps:** patch Go 1.26.9 and golang.org/x/net v0.60.0 security fixes ([#78](https://github.com/maks3201/decision-model-operator/issues/78)) ([3af48b2](https://github.com/maks3201/decision-model-operator/commit/3af48b20f7e96dc3ded5175322e93ab53c31ca84))
* do not roll back a healthy stable while its Deployment is rolling out ([7f83f7d](https://github.com/maks3201/decision-model-operator/commit/7f83f7d56c711f67abb73bc4fac5675fcbc4ded5))
* **eval:** hold the candidate while its dataset is missing instead of rolling it back ([323308f](https://github.com/maks3201/decision-model-operator/commit/323308f85d0cda9fba5f63010399fcc52860a1bb))
* **eval:** invalidate a held result when the dataset content changes ([9128379](https://github.com/maks3201/decision-model-operator/commit/912837945a0707ec8632c6469517e12815a74eb9))
* **eval:** score questions are evaluated instead of always counted wrong ([9128379](https://github.com/maks3201/decision-model-operator/commit/912837945a0707ec8632c6469517e12815a74eb9))
* fail a calibration gate with no calibrated cases and version the scorer ([995e621](https://github.com/maks3201/decision-model-operator/commit/995e62122c83cd0211e0fde6b160be83bd9b1d4f))
* keep maintaining the serving stable when the new spec fails preflight ([#55](https://github.com/maks3201/decision-model-operator/issues/55)) ([f1791e6](https://github.com/maks3201/decision-model-operator/commit/f1791e6541e48aafa8bd4d7be09973418383e0e7))
* make the score tolerance part of the evaluation identity ([#54](https://github.com/maks3201/decision-model-operator/issues/54)) ([47e245c](https://github.com/maks3201/decision-model-operator/commit/47e245c15fbc9146210e3508bc0885bc07407827))
* never collect the store or the rollback target the stable still needs ([7f83f7d](https://github.com/maks3201/decision-model-operator/commit/7f83f7d56c711f67abb73bc4fac5675fcbc4ded5))
* **ollaya:** keep score probabilities and mark rejected decide requests ([634fe14](https://github.com/maks3201/decision-model-operator/commit/634fe14c68e90e218883f6dddc3d40531ba95e6f))
* **ollaya:** refuse runtime redirects and classify a registry 404 before reading the body ([#53](https://github.com/maks3201/decision-model-operator/issues/53)) ([66f5f21](https://github.com/maks3201/decision-model-operator/commit/66f5f21ceb75a775c6f6b8074276538b2d774a7d))
* PDB before the traffic switch, missing Secrets as conditions, one-shot retry token, registry flag validation ([4975939](https://github.com/maks3201/decision-model-operator/commit/4975939ce22cefa0ac19df25ad15a49c7fb56553))
* race-free rollout budget admission; no PVC before admission ([995e621](https://github.com/maks3201/decision-model-operator/commit/995e62122c83cd0211e0fde6b160be83bd9b1d4f))
* record a candidate failure before deleting it; keep the store recovery bound in status ([995e621](https://github.com/maks3201/decision-model-operator/commit/995e62122c83cd0211e0fde6b160be83bd9b1d4f))
* record a post-promotion rollback in status before moving traffic ([634fe14](https://github.com/maks3201/decision-model-operator/commit/634fe14c68e90e218883f6dddc3d40531ba95e6f))
* reject an API-key Secret without the referenced key ([9128379](https://github.com/maks3201/decision-model-operator/commit/912837945a0707ec8632c6469517e12815a74eb9))
* report a rejected candidate on Resolved and abandon a superseded candidate ([ea4024a](https://github.com/maks3201/decision-model-operator/commit/ea4024a22b370f4765ae261abd0014dda155ae53))
* spec.image sets the serving image and is part of the revision, not only the prefetch Job ([a472e7c](https://github.com/maks3201/decision-model-operator/commit/a472e7c46add4e439721b3af1f161c3326537080))
* stop publishing a hash of the API key; hold the rollout on a rejected golden case ([4975939](https://github.com/maks3201/decision-model-operator/commit/4975939ce22cefa0ac19df25ad15a49c7fb56553))
* trust a prefetch Pod only through its Job UID ([995e621](https://github.com/maks3201/decision-model-operator/commit/995e62122c83cd0211e0fde6b160be83bd9b1d4f))

## [0.3.0](https://github.com/maks3201/decision-model-operator/compare/v0.2.1...v0.3.0) (2026-10-06)


### Features

* **api:** add spec.cache.downloadTokenSecretRef for private or gated weights ([003292f](https://github.com/maks3201/decision-model-operator/commit/003292fc26fe97fe0b38fe920d186ec3610a08e5))
* download model weights from a Hugging Face mirror (--ollaya-hf-endpoint) ([003292f](https://github.com/maks3201/decision-model-operator/commit/003292fc26fe97fe0b38fe920d186ec3610a08e5))
* **ollaya:** default to the Ollaya 0.10.0 runtime ([003292f](https://github.com/maks3201/decision-model-operator/commit/003292fc26fe97fe0b38fe920d186ec3610a08e5))

## [0.2.1](https://github.com/maks3201/decision-model-operator/compare/v0.2.0...v0.2.1) (2026-10-05)


### Features

* **olm:** describe DecisionModel fields and owned resources in the CSV ([e370f06](https://github.com/maks3201/decision-model-operator/commit/e370f0671211b77361959a7bd224d40544573a79))
* **release:** attach SLSA build provenance to the release files ([7a551e9](https://github.com/maks3201/decision-model-operator/commit/7a551e9db6a6317e747931c5eb2c59db4e1353d5))


### Bug Fixes

* **olm:** keep the sample dataset ConfigMap out of the bundle ([9439859](https://github.com/maks3201/decision-model-operator/commit/9439859df561f1003a4cbd6a8436e1ca3e5763bd))


### Documentation

* keep install versions current and describe the roadmap by stage ([#6](https://github.com/maks3201/decision-model-operator/issues/6)) ([cc19c3b](https://github.com/maks3201/decision-model-operator/commit/cc19c3b8db66305c471680228ec28ffe8d6e5c32))

## [0.2.0](https://github.com/maks3201/decision-model-operator/compare/v0.1.1...v0.2.0) (2026-10-05)


### Features

* **olm:** add an OLM bundle for OperatorHub ([20045f4](https://github.com/maks3201/decision-model-operator/commit/20045f4c65bcc69202d927f64fd851c67360a806))
* **release:** sign images, charts and release files with cosign; attach SBOM and provenance ([1bffd1d](https://github.com/maks3201/decision-model-operator/commit/1bffd1d1ff011b62053a6caa216fe04acee36443))


### Bug Fixes

* **engine:** make model name canonicalisation idempotent ([45244a7](https://github.com/maks3201/decision-model-operator/commit/45244a786a569d00e4b71179389333711078dc98))

## [0.1.1](https://github.com/maks3201/decision-model-operator/compare/v0.1.0...v0.1.1) (2026-10-05)


### Bug Fixes

* **chart:** use a valid Artifact Hub category and capability level ([2be718c](https://github.com/maks3201/decision-model-operator/commit/2be718c9b19121fd5f243b6bade0c1a9236e63f4))

## 0.1.0 (2026-10-04)


### Features

* initial release ([605cf4c](https://github.com/maks3201/decision-model-operator/commit/605cf4cc0022ed322f3474c50a0f2e893ba53ac6))
