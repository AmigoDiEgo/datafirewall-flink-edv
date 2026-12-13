package com.gpb.datafirewall.services;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.gpb.datafirewall.bundle.CacheBundleState;
import com.gpb.datafirewall.model.DictionaryRuntime;
import com.gpb.datafirewall.model.Rule;
import com.gpb.datafirewall.rule.RulesReloader;
import org.apache.flink.api.java.utils.ParameterTool;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

/** No API/HTTP/Ignite dependencies. One atomic activation per full cache bundle. */
public final class RulesCacheRuntime implements AutoCloseable {

    public static final String CACHE_COMPILED_RULES="compiled_rules";
    public static final String CACHE_POLITICS="politics";
    public static final String CACHE_GENDER_MAPPING="gender_mapping";
    public static final String CACHE_TYPE_DUL_MAPPING="type_dul_mapping";

    private final AtomicReference<PreparedRuntime> active =
            new AtomicReference<>(new PreparedRuntime(RulesCacheSnapshot.empty(), DynamicHandler.FLINK));

    private final ObjectMapper mapper;
    private final RulesReloader reloader = new RulesReloader();
    private static final TypeReference<List<Map<String, String>>> DICTIONARY_ITEMS =
            new TypeReference<List<Map<String, String>>>() {};

    public RulesCacheRuntime(
            ObjectMapper mapper,
            String jwt) {
        this.mapper = mapper == null ? new ObjectMapper() : mapper;
    }

    public void open(ParameterTool pt) { /* no remote initialization */ }

    public RulesCacheSnapshot prepare(CacheBundleState bundle) {
        bundle.verify();
        RulesReloader.PreparedRules prepared =
                reloader.loadFromBytecodes(
                        bundle.classNameToBytecode(),
                        bundle.compiledRulesVersion()
                );

        validateReferences(bundle, prepared.rules());
        Map<String, List<Map<String, String>>> dictionaries = parseDictionaries(bundle.ruleDictionaries());
        // Compiled rule bytecode reads through this static holder; install before activation.
        DictionaryRuntime.install(dictionaries);
        return new RulesCacheSnapshot(
                prepared.rules(),
                bundle.dataset2ControlArea(),
                bundle.controlAreaRules(),
                bundle.errorMessages(),
                bundle.datasetExclusion(),
                bundle.filterFlags(),
                bundle.genderMapping(),
                bundle.typeDulMapping(),
                dictionaries,
                prepared.version(),
                bundle.politicsVersion()
        );
    }

    private Map<String, List<Map<String, String>>> parseDictionaries(Map<String, String> encoded) {
        if (encoded == null || encoded.isEmpty()) {
            return Map.of();
        }
        Map<String, List<Map<String, String>>> result = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : encoded.entrySet()) {
            if (entry.getKey() == null || entry.getValue() == null) {
                throw new IllegalArgumentException("Null dictionary entry for code " + entry.getKey());
            }
            List<Map<String, String>> items;
            try {
                items = mapper.readValue(entry.getValue(), DICTIONARY_ITEMS);
            } catch (Exception ex) {
                throw new IllegalArgumentException("Cannot parse dictionary JSON for code " + entry.getKey(), ex);
            }
            List<Map<String, String>> frozen = new ArrayList<>(items.size());
            for (Map<String, String> item : items) {
                frozen.add(item == null
                        ? Collections.emptyMap()
                        : Collections.unmodifiableMap(new LinkedHashMap<>(item)));
            }
            result.put(entry.getKey(), Collections.unmodifiableList(frozen));
        }
        return Collections.unmodifiableMap(result);
    }

    private static void validateReferences(CacheBundleState bundle, Map<String, Rule> rules) {
        bundle.controlAreaRules().forEach((area, fields) -> fields.forEach((field, ids) -> {
            for (String id : ids) {
                if (RuleIdLookup.resolve(rules, id) == null) {
                    throw new IncompatibleCacheBundleException("Bundle rules=" + bundle.compiledRulesVersion() + " politics=" + bundle.politicsVersion()
                            + " references missing rule=" + id + " area=" + area + " field=" + field);
                }
            }
        }));
        bundle.dataset2ControlArea().forEach((dataset, area) -> {
            if (!bundle.controlAreaRules().containsKey(area)) {
                throw new IncompatibleCacheBundleException("Bundle rules=" + bundle.compiledRulesVersion() + " politics=" + bundle.politicsVersion()
                        + " dataset=" + dataset + " references missing control area=" + area);
            }
        });
    }

    public void activate(RulesCacheSnapshot prepared) {
        if (prepared == null || prepared.compiledRulesVersion() == null || prepared.politicsVersion() == null)
                throw new IllegalArgumentException("Invalid snapshot");
        activate(new PreparedRuntime(prepared, DynamicHandler.FLINK));
    }

    public void activate(PreparedRuntime prepared) {
        if (prepared == null || prepared.compiledRulesVersion() == null || prepared.politicsVersion() == null)
            throw new IllegalArgumentException("Invalid runtime bundle");
        active.set(prepared);
    }

    public PreparedRuntime activeRuntime() { return active.get(); }

    public RulesCacheSnapshot snapshot() {
        return active.get().snapshot();
    }

    public Map<String,Rule> rulesSnapshot() {
        return snapshot().compiledRules();
    }

    public int rulesSize() {
        return snapshot().compiledRules().size();
    }

    public String controlAreaByDataset(String ds) {
        return snapshot().controlAreaByDataset(ds);
    }

    public Map<String,Set<String>> fieldToRules(String area) {
        return snapshot().fieldToRules(area);
    }

    public Set<String> referencedFields(String area) {
        return snapshot().referencedFields(area);
    }

    public Map<String,Set<String>> referencedFieldsByRuleSnapshot() {
        return snapshot().referencedFieldsByRule();
    }

    public Map<String,Map<String,String>> errorMessagesSnapshot() {
        return snapshot().errorMessagesByRule();
    }

    public Set<String> excludedBlocks(String area) {
        return snapshot().excludedBlocks(area);
    }

    public Boolean filterFlag(String area) {
        return snapshot().filterFlag(area);
    }

    public int dataset2ControlAreaSize() {
        return snapshot().dataset2ControlArea().size();
    }

    public int controlAreaRulesSize() {
        return snapshot().controlAreaRules().size();
    }

    public int errorMessagesSize() {
        return snapshot().errorMessagesByRule().size();
    }

    public int datasetExclusionSize() {
        return snapshot().excludedBlocksByControlArea().size();
    }

    public int filterFlagSize() {
        return snapshot().filterFlagsByControlArea().size();
    }

    public Map<String,String> genderMappingSnapshot() {
        return snapshot().genderMapping();
    }

    public Map<String,String> typeDulMappingSnapshot() {
        return snapshot().typeDulMapping();
    }

    public int genderMappingSize() {
        return snapshot().genderMapping().size();
    }

    public int typeDulMappingSize() {
        return snapshot().typeDulMapping().size();
    }

    public int referencedRulesSize() {
        return snapshot().referencedFieldsByRule().size();
    }

    public int referencedControlAreasSize() {
        return snapshot().referencedFieldsByControlArea().size();
    }

    public long compiledRulesVersion() {
        return numeric(snapshot().compiledRulesVersion());
    }

    public long politicsVersion() {
        return numeric(snapshot().politicsVersion());
    }

    private static long numeric(String s) {
        try {
            return Long.parseLong(s);
        } catch (Exception ex) {
            return -1;
        }
    }
    
    @Override public void close() { /* nothing to close */ }
}
