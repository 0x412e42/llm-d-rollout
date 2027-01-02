{{- define "model.image" -}}
{{- $image := .Values.image -}}
{{- if not $image.digest -}}
{{- printf "%s:%v" $image.repository (required "set image.digest or image.tag" $image.tag) -}}
{{- else if regexMatch "^sha256:[a-f0-9]{64}$" $image.digest -}}
{{- printf "%s@%s" $image.repository $image.digest -}}
{{- else -}}
{{- fail (printf "image.digest %q must be sha256: and 64 hex digits" $image.digest) -}}
{{- end -}}
{{- end }}

{{- define "model.configData" -}}
{{- dict "config.yaml" (toYaml .Values.config) | toYaml -}}
{{- end }}

{{- define "model.shortHash" -}}
{{- toJson . | sha256sum | trunc 10 -}}
{{- end }}

{{- define "model.revision" -}}
{{- include "model.shortHash" (dict
  "image" (include "model.image" .)
  "args" .Values.args
  "env" .Values.env
  "config" (include "model.configData" .)
  "salt" (toString .Values.revisionSalt)) -}}
{{- end }}

{{- define "model.deploymentName" -}}
{{- printf "%s-%s" .Values.name (include "model.revision" .) -}}
{{- end }}

{{- define "model.configName" -}}
{{- printf "%s-config-%s" .Values.name (include "model.shortHash" (include "model.configData" .)) -}}
{{- end }}

{{/*
The controller owns the replicas of a deployed revision. Only the first revision
starts with pods of its own.
*/}}
{{- define "model.replicas" -}}
{{- $live := lookup "apps/v1" "Deployment" .Release.Namespace (include "model.deploymentName" .) -}}
{{- if $live -}}
{{- $live.spec.replicas -}}
{{- else if lookup "rollout.llm-d.ai/v1alpha1" "InferenceCanary" .Release.Namespace .Values.name -}}
0
{{- else -}}
{{- .Values.stableReplicas -}}
{{- end -}}
{{- end }}

{{- define "model.podTemplate" -}}
metadata:
  labels:
    {{- toYaml .Values.podLabels | nindent 4 }}
    {{ .Values.versionLabel }}: {{ include "model.revision" . | quote }}
    {{ .Values.classLabel.key | default "track" }}: {{ .Values.classLabel.pending | default "pending" }}
spec:
  terminationGracePeriodSeconds: 120
  containers:
    - name: engine
      image: {{ include "model.image" . | quote }}
      imagePullPolicy: {{ .Values.image.pullPolicy }}
      args:
        {{- toYaml .Values.args | nindent 8 }}
      {{- with .Values.env }}
      env:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      ports:
        - {name: http, containerPort: {{ .Values.config.port }}}
      readinessProbe:
        httpGet: {path: /health, port: http}
        periodSeconds: 5
      # Requests the router has already sent here still arrive.
      lifecycle: {preStop: {sleep: {seconds: 15}}}
      {{- with .Values.resources }}
      resources:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      volumeMounts:
        - {name: config, mountPath: /etc/engine, readOnly: true}
  volumes:
    - name: config
      configMap: {name: {{ include "model.configName" . }}}
{{- end }}

{{- define "model.checksumAnnotation" -}}
sample-model/pod-template-checksum
{{- end }}

{{/*
A change outside the revision would restart the pods of a deployed revision in
place and drop their cache.
*/}}
{{- define "model.checkPodTemplate" -}}
{{- $name := include "model.deploymentName" .root -}}
{{- $live := lookup "apps/v1" "Deployment" .root.Release.Namespace $name | default dict -}}
{{- $deployed := dig "metadata" "annotations" (include "model.checksumAnnotation" .) "" $live -}}
{{- if and $deployed (ne $deployed .checksum) -}}
{{- fail (printf "Deployment %s exists and its pods would change without a new revision. Set another revisionSalt to roll the change out." $name) -}}
{{- end -}}
{{- end }}
