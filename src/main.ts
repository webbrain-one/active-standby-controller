import * as k8s from '@kubernetes/client-node'
import { V1Pod, V1Service } from '@kubernetes/client-node'
import { Core_v1Api } from './util'

const kc = new k8s.KubeConfig(); kc.loadFromDefault()
const k8sApi = kc.makeApiClient(Core_v1Api)

const watch = new k8s.Watch(kc)
const svcCache = new k8s.ListWatch('/api/v1/services', watch, f => f([]))
const podCache = new k8s.ListWatch('/api/v1/pods', watch, f => f([]))

const serviceModeAnnotation = 'qoqo.dev/service-mode'
const podDesignationLabel = 'qoqo.dev/pod-designation'

// 1. The controller listens for services with the annotation `qoqo.dev/service-mode: active-standby`.
// 2. When found, it'll look at the pods the service selects, and check to see if there's an active pod.
// 3. If there isn't one, promote the first pod by labeling it with `qoqo.dev/pod-designation: active`.
// 4. Now augment the annotated service's selectors with the same label so it only selects the active pod.

const loop = async () => {
    svcCache.list()
        .map(svc => svc as V1Service)
        .filter(svc => (svc.metadata.annotations || {})[serviceModeAnnotation])
        .forEach(async svc => {
            const ns = svc.metadata.namespace

            // get our service's selectors both with and without our custom pod designation label
            const selectors = svc.spec.selector
            const { [podDesignationLabel]: _, ...ogSelectors } = selectors

            // look at all pods matching the service selector in our service's namespace
            const allMatchingPods = podCache.list(ns)
                .map(pod => pod as V1Pod)
                .filter(pod => {
                    const labels = pod.metadata.labels || {}
                    return Object.keys(ogSelectors).every(k => ogSelectors[k] === labels[k])
                })

            const eligiblePods = allMatchingPods.filter(pod => pod.status.phase === 'Running' && pod.status.containerStatuses.every(status => status.ready))

            // choose the first eligible pod to be active
            const activePod = eligiblePods[0]
            const activePodName = activePod ? activePod.metadata.name : null

            // ensure only the chosen pod has the active label
            const updates = allMatchingPods.map(pod => {
                const currentActive = (pod.metadata.labels || {})[podDesignationLabel] === 'active'
                const shouldBeActive = pod.metadata.name === activePodName
                if (currentActive !== shouldBeActive) {
                    return k8sApi.patchNamespacedPod(
                        pod.metadata.name,
                        ns,
                        { metadata: { labels: { [podDesignationLabel]: shouldBeActive ? 'active' : null } } },
                    ).catch(err => {
                        console.info(`[${ns}] Failed to patch pod ${pod.metadata.name} for service ${svc.metadata.name}: ${err.body.code}`)
                    })
                }
                return Promise.resolve()
            })

            await Promise.all(updates)

            // add the pod designation label as a selector to our service if it doesn't exist so it can select our active pod
            if (selectors[podDesignationLabel] !== 'active') {
                const res = await k8sApi.patchNamespacedService(
                    svc.metadata.name,
                    svc.metadata.namespace,
                    { spec: { selector: { [podDesignationLabel]: 'active' } } },
                ).catch(err => {
                    console.info(`[${ns}] Failed to augment service ${svc.metadata.name} with ${podDesignationLabel}=active selector: ${err.body.code}`)
                })
                if (res) {
                    console.info(`[${ns}] Augmented active-standby service ${svc.metadata.name} with ${podDesignationLabel}=active selector`)
                }
            }
        })
    setTimeout(loop, 1000)
}

console.info(`Targeting API server at ${k8sApi.basePath}`)
console.info(`Starting active-standby service controller...`)
loop()
