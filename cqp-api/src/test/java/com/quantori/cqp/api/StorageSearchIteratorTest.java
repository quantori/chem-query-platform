package com.quantori.cqp.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.quantori.cqp.api.model.ExactParams;
import com.quantori.cqp.api.model.ReactionParticipantRole;
import com.quantori.cqp.api.model.SearchType;
import com.quantori.cqp.api.model.SimilarityParams;
import com.quantori.cqp.api.model.StorageRequest;
import com.quantori.cqp.api.model.SubstructureParams;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.List;

/**
 * Checks that the default {@code searchIterator} implementations take the search query from the
 * parameters that belong to the requested search type.
 */
@ExtendWith(MockitoExtension.class)
class StorageSearchIteratorTest {

  private static final String LIBRARY_ID = "library";
  private static final String SIMILARITY_QUERY = "c1ccccc1O";
  private static final String SUBSTRUCTURE_QUERY = "C1CCCCC1";
  private static final String EXACT_QUERY = "CCO";
  private static final String REACTION_QUERY = "CCO>>CC=O";

  private static final byte[] SIMILARITY_FINGERPRINT = {1};
  private static final byte[] SUBSTRUCTURE_FINGERPRINT = {2};
  private static final byte[] EXACT_FINGERPRINT = {3};

  @Mock
  private StorageMolecules storageMolecules;

  @Mock
  private MoleculesFingerprintCalculator moleculesFingerprintCalculator;

  @Mock
  private StorageReactions storageReactions;

  @Mock
  private ReactionsFingerprintCalculator reactionsFingerprintCalculator;

  @Test
  void similaritySearch_usesSimilarityParamsQuery() {
    var similarityParams = SimilarityParams.builder().searchQuery(SIMILARITY_QUERY).build();
    var request = StorageRequest.builder()
      .indexIds(List.of(LIBRARY_ID))
      .searchType(SearchType.similarity)
      .similarityParams(similarityParams)
      .build();
    stubMolecules();
    when(moleculesFingerprintCalculator.similarityFingerprint(SIMILARITY_QUERY)).thenReturn(SIMILARITY_FINGERPRINT);

    storageMolecules.searchIterator(request);

    verify(storageMolecules).searchSim(eq(new String[] {LIBRARY_ID}), eq(SIMILARITY_FINGERPRINT), any(),
      same(similarityParams), any(), any());
  }

  @Test
  void similaritySearch_prefersSimilarityQueryOverSubstructureQuery() {
    var similarityParams = SimilarityParams.builder().searchQuery(SIMILARITY_QUERY).build();
    var request = StorageRequest.builder()
      .indexIds(List.of(LIBRARY_ID))
      .searchType(SearchType.similarity)
      .similarityParams(similarityParams)
      .substructureParams(SubstructureParams.builder().searchQuery(SUBSTRUCTURE_QUERY).build())
      .build();
    stubMolecules();
    when(moleculesFingerprintCalculator.similarityFingerprint(SIMILARITY_QUERY)).thenReturn(SIMILARITY_FINGERPRINT);

    storageMolecules.searchIterator(request);

    verify(moleculesFingerprintCalculator, never()).similarityFingerprint(SUBSTRUCTURE_QUERY);
    verify(storageMolecules).searchSim(any(), eq(SIMILARITY_FINGERPRINT), any(), same(similarityParams), any(),
      any());
  }

  @Test
  void similaritySearch_fallsBackToSubstructureQueryWhenSimilarityQueryMissing() {
    var similarityParams = SimilarityParams.builder().build();
    var request = StorageRequest.builder()
      .indexIds(List.of(LIBRARY_ID))
      .searchType(SearchType.similarity)
      .similarityParams(similarityParams)
      .substructureParams(SubstructureParams.builder().searchQuery(SUBSTRUCTURE_QUERY).build())
      .build();
    stubMolecules();
    when(moleculesFingerprintCalculator.similarityFingerprint(SUBSTRUCTURE_QUERY)).thenReturn(SIMILARITY_FINGERPRINT);

    storageMolecules.searchIterator(request);

    verify(storageMolecules).searchSim(any(), eq(SIMILARITY_FINGERPRINT), any(), same(similarityParams), any(),
      any());
  }

  @Test
  void reactionSubstructureSearch_usesSubstructureParamsQuery() {
    var substructureParams = SubstructureParams.builder().searchQuery(REACTION_QUERY).build();
    var request = StorageRequest.builder()
      .indexIds(List.of(LIBRARY_ID))
      .searchType(SearchType.substructure)
      .role(ReactionParticipantRole.reaction)
      .substructureParams(substructureParams)
      .build();
    stubReactions();
    when(reactionsFingerprintCalculator.substructureReactionFingerprint(REACTION_QUERY))
      .thenReturn(SUBSTRUCTURE_FINGERPRINT);

    storageReactions.searchIterator(request);

    verify(storageReactions).searchReactions(eq(new String[] {LIBRARY_ID}), eq(SUBSTRUCTURE_FINGERPRINT),
      same(substructureParams));
  }

  @ParameterizedTest
  @EnumSource(value = ReactionParticipantRole.class,
    names = {"reactant", "product", "spectator", "solvent", "catalyst"})
  void participantSubstructureSearch_usesSubstructureParamsQuery(ReactionParticipantRole role) {
    var substructureParams = SubstructureParams.builder().searchQuery(SUBSTRUCTURE_QUERY).build();
    var request = StorageRequest.builder()
      .indexIds(List.of(LIBRARY_ID))
      .searchType(SearchType.substructure)
      .role(role)
      .substructureParams(substructureParams)
      .build();
    stubReactions();
    when(reactionsFingerprintCalculator.substructureFingerprint(SUBSTRUCTURE_QUERY))
      .thenReturn(SUBSTRUCTURE_FINGERPRINT);

    storageReactions.searchIterator(request);

    verify(storageReactions).searchSub(eq(new String[] {LIBRARY_ID}), eq(SUBSTRUCTURE_FINGERPRINT),
      same(substructureParams), eq(role));
  }

  @Test
  void reactionSubstructureSearch_prefersSubstructureQueryOverExactQuery() {
    var substructureParams = SubstructureParams.builder().searchQuery(REACTION_QUERY).build();
    var request = StorageRequest.builder()
      .indexIds(List.of(LIBRARY_ID))
      .searchType(SearchType.substructure)
      .role(ReactionParticipantRole.reaction)
      .exactParams(ExactParams.builder().searchQuery(EXACT_QUERY).build())
      .substructureParams(substructureParams)
      .build();
    stubReactions();
    when(reactionsFingerprintCalculator.substructureReactionFingerprint(REACTION_QUERY))
      .thenReturn(SUBSTRUCTURE_FINGERPRINT);

    storageReactions.searchIterator(request);

    verify(reactionsFingerprintCalculator, never()).substructureReactionFingerprint(EXACT_QUERY);
    verify(storageReactions).searchReactions(any(), eq(SUBSTRUCTURE_FINGERPRINT), same(substructureParams));
  }

  @Test
  void reactionSubstructureSearch_fallsBackToExactQueryWhenSubstructureQueryMissing() {
    var substructureParams = SubstructureParams.builder().build();
    var request = StorageRequest.builder()
      .indexIds(List.of(LIBRARY_ID))
      .searchType(SearchType.substructure)
      .role(ReactionParticipantRole.reaction)
      .exactParams(ExactParams.builder().searchQuery(REACTION_QUERY).build())
      .substructureParams(substructureParams)
      .build();
    stubReactions();
    when(reactionsFingerprintCalculator.substructureReactionFingerprint(REACTION_QUERY))
      .thenReturn(SUBSTRUCTURE_FINGERPRINT);

    storageReactions.searchIterator(request);

    verify(storageReactions).searchReactions(any(), eq(SUBSTRUCTURE_FINGERPRINT), same(substructureParams));
  }

  @Test
  void reactionAllSearch_doesNotRequireSearchParams() {
    var request = StorageRequest.builder()
      .indexIds(List.of(LIBRARY_ID))
      .searchType(SearchType.all)
      .build();
    when(storageReactions.searchIterator(any())).thenCallRealMethod();
    when(storageReactions.fingerPrintCalculator()).thenReturn(reactionsFingerprintCalculator);

    storageReactions.searchIterator(request);

    var substructureParams = ArgumentCaptor.forClass(SubstructureParams.class);
    verify(storageReactions).searchReactions(eq(new String[] {LIBRARY_ID}), eq(new byte[0]),
      substructureParams.capture());
    assertEquals("", substructureParams.getValue().getSearchQuery());
  }

  @Test
  void reactionExactSearch_usesExactParamsQuery() {
    var exactParams = ExactParams.builder().searchQuery(EXACT_QUERY).build();
    var request = StorageRequest.builder()
      .indexIds(List.of(LIBRARY_ID))
      .searchType(SearchType.exact)
      .role(ReactionParticipantRole.reactant)
      .exactParams(exactParams)
      .build();
    stubReactions();
    when(reactionsFingerprintCalculator.exactFingerprint(EXACT_QUERY)).thenReturn(EXACT_FINGERPRINT);

    storageReactions.searchIterator(request);

    verify(storageReactions).searchExact(eq(new String[] {LIBRARY_ID}), eq(EXACT_FINGERPRINT), same(exactParams),
      eq(ReactionParticipantRole.reactant));
  }

  private void stubMolecules() {
    when(storageMolecules.searchIterator(any())).thenCallRealMethod();
    when(storageMolecules.fingerPrintCalculator()).thenReturn(moleculesFingerprintCalculator);
  }

  private void stubReactions() {
    when(storageReactions.searchIterator(any())).thenCallRealMethod();
    when(storageReactions.fingerPrintCalculator()).thenReturn(reactionsFingerprintCalculator);
  }
}
